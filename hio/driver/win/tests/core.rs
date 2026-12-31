#![cfg(target_os = "windows")]

//! Integration tests of the Windows completion-port core.
//!
//! The suite pins the observable contracts of the platform layer: the probe
//! reports the cores the kernel reports, group-aware pinning round-trips on the
//! calling thread, the performance counter is monotonic, a wake against a
//! running loop stays in user space, and completions of a burst larger than one
//! harvest batch all come back without leaking a slot or a page.

#![expect(
  clippy::disallowed_methods,
  reason = "the test drives a real remote wake from another thread"
)]
use std::{
  cell::Cell,
  pin::pin,
  rc::Rc,
  sync::{
    Arc,
    atomic::{AtomicBool, AtomicUsize, Ordering},
  },
  task::{Context, Poll, Wake, Waker},
  thread::{self, ThreadId},
  time::{Duration, Instant},
};

use hio_trait::{
  AuxDrain, Clock, CoreKind, DriverCfg, IoDriver, Placement, Platform, RemoteWake, Topology,
};
use hio_win::{WinClock, WinDriver, WinPlatform, WinTopo, mono_now_ns};
use windows_sys::Win32::System::IO::{OVERLAPPED, PostQueuedCompletionStatus};

/// Wall-clock bound of one asynchronous test step.
const TEST_TIMEOUT: Duration = Duration::from_secs(5);

/// Pause between two wake-ups of a helper thread.
const ARM_WAIT: Duration = Duration::from_millis(20);

/// Futures one burst keeps in flight; above the driver's 256-entry harvest cap.
const BURST_CNT: usize = 300;

/// Completions one harvest call may return.
const HARVEST_CAP: usize = 256;

/// Reclaim turns that must be enough to return every idle page.
const RECLAIM_TURN_CNT: usize = 32;

/// Items one auxiliary drain reports per turn.
const AUX_ITEM_CNT: usize = 3;

#[test]
fn topo_probe_select_and_pin() {
  let topo = WinTopo::probe().expect("probe the Windows topology");
  let cpu_li = topo.allowed_cpu_li();
  assert!(!cpu_li.is_empty(), "the kernel must report an allowed CPU");
  for cpu in cpu_li {
    assert!(
      matches!(cpu.kind, CoreKind::Perf | CoreKind::Eff),
      "the probe must classify every physical core"
    );
  }

  let selected_li = topo.select_core_li(2, Placement::PerfCoreFirst);
  assert_eq!(
    selected_li.len(),
    2.min(cpu_li.len()),
    "the selection honours the requested count"
  );
  for cpu in &selected_li {
    let allowed = cpu_li
      .iter()
      .find(|entry| entry.id == cpu.id)
      .expect("a selected CPU must come from the allowed set");
    assert_eq!(
      allowed.numa, cpu.numa,
      "the selection must preserve the NUMA node"
    );
  }

  // The pin is visible only on the thread that raised it.
  let cpu = selected_li[0];
  WinTopo::pin_current(&cpu).expect("pin the calling thread");
  assert!(
    WinTopo::pin_verify(cpu.id),
    "the group affinity must round-trip"
  );
}

#[test]
fn clock_counts_forward() {
  let clock = WinClock;
  let first = clock.now_ns();
  assert!(first > 0, "the performance counter must report a live tick");
  let second = mono_now_ns();
  assert!(
    second >= first,
    "the monotonic clock must not run backwards"
  );
  assert!(clock.now_ns() >= second, "the clock must keep counting");
}

#[test]
fn wake_against_running_loop_costs_no_post() {
  let (driver, wake) =
    WinPlatform::new_driver(&DriverCfg::new()).expect("create the Windows driver");
  // A fresh loop is awake, so a sender stays in user space.
  wake.wake().expect("wake a running loop");
  assert_eq!(
    wake.post_cnt(),
    0,
    "a running loop must not reach the kernel"
  );

  // A helper keeps ringing the loop, because a wake that lands before the loop
  // resets to idle only turns the next turn into a non-blocking scan.
  let stop = Arc::new(AtomicBool::new(false));
  let helper_stop = Arc::clone(&stop);
  let helper_wake = wake.clone();
  let helper = thread::spawn(move || {
    let deadline = Instant::now() + TEST_TIMEOUT;
    while !helper_stop.load(Ordering::Acquire) && Instant::now() < deadline {
      thread::sleep(ARM_WAIT);
      helper_wake.wake().expect("wake the parked loop");
    }
  });
  // The timeout only bounds a lost wake; the helper has to end the wait well
  // before it expires, so the parked loop is still the path under test.
  let deadline = Instant::now() + TEST_TIMEOUT;
  while driver.wake_event_cnt() == 0 && Instant::now() < deadline {
    driver
      .submit_wait(Some(TEST_TIMEOUT))
      .expect("park until the helper rings");
  }
  stop.store(true, Ordering::Release);
  helper.join().expect("waking helper");
  assert!(
    wake.post_cnt() >= 1,
    "a sleeping loop must receive one kernel post"
  );
  assert!(
    driver.wake_event_cnt() >= 1,
    "the wake must be harvested by the loop"
  );

  // The loop is gone, so a late wake becomes a no-op instead of an error.
  drop(driver);
  wake
    .wake()
    .expect("a wake after the loop is gone must be a no-op");
}

#[test]
fn nop_burst_harvests_in_batch() {
  let (driver, _wake) = WinDriver::new(&DriverCfg::new()).expect("create the Windows driver");
  let mut cx = Context::from_waker(Waker::noop());
  let mut fut_li: Vec<_> = (0..BURST_CNT).map(|_| Box::pin(driver.nop())).collect();
  assert_eq!(
    driver.live_slot_cnt(),
    BURST_CNT,
    "every posted no-op must own one slot"
  );

  let mut harvest_li = Vec::new();
  for fut in &mut fut_li {
    loop {
      match fut.as_mut().poll(&mut cx) {
        Poll::Ready(res) => {
          res.expect("a posted no-op completes successfully");
          break;
        }
        Poll::Pending => {
          let done = driver
            .submit_wait(Some(ARM_WAIT))
            .expect("harvest the posted completions");
          assert!(done > 0, "a queued completion must be harvested");
          harvest_li.push(done);
        }
      }
    }
  }
  assert_eq!(
    harvest_li.iter().sum::<usize>(),
    BURST_CNT,
    "every completion must be counted"
  );
  assert!(
    harvest_li.contains(&HARVEST_CAP),
    "a burst above the batch cap must fill one harvest"
  );
  assert_eq!(
    driver.live_slot_cnt(),
    0,
    "polling must release every completed slot"
  );

  assert!(
    driver.live_page_cnt() > 0,
    "the burst must have opened pages"
  );
  for _ in 0..RECLAIM_TURN_CNT {
    driver.reclaim_idle();
  }
  assert_eq!(
    driver.live_page_cnt(),
    0,
    "idle pages must return to the allocator"
  );
  assert!(
    !driver.has_dirty_reclaim(),
    "a drained loop has nothing left to reclaim"
  );
}

#[test]
fn nop_round_trips_after_page_reclaim() {
  let (driver, _wake) = WinDriver::new(&DriverCfg::new()).expect("create the Windows driver");
  run_nop(&driver);
  for _ in 0..RECLAIM_TURN_CNT {
    driver.reclaim_idle();
  }
  assert_eq!(
    driver.live_page_cnt(),
    0,
    "the idle page must return to the allocator"
  );

  // The next no-op opens a fresh page and rebuilds its cache entry, so the
  // completion must still resolve back to its slot.
  run_nop(&driver);
  assert_eq!(driver.live_slot_cnt(), 0, "the fresh slot must be released");
  for _ in 0..RECLAIM_TURN_CNT {
    driver.reclaim_idle();
  }
  assert_eq!(
    driver.live_page_cnt(),
    0,
    "the rebuilt page must be reclaimable"
  );
  assert!(
    !driver.has_dirty_reclaim(),
    "the cache must be clean after reclaim"
  );
}

#[test]
fn completed_nop_does_not_orphan_on_drop() {
  let (driver, _wake) = WinDriver::new(&DriverCfg::new()).expect("create the Windows driver");
  let mut cx = Context::from_waker(Waker::noop());
  let mut fut = Box::pin(driver.nop());
  loop {
    match fut.as_mut().poll(&mut cx) {
      Poll::Ready(res) => {
        res.expect("a posted no-op completes successfully");
        break;
      }
      Poll::Pending => {
        driver
          .submit_wait(Some(ARM_WAIT))
          .expect("harvest the posted completion");
      }
    }
  }
  // The poll released the slot already, so dropping the finished future must
  // leave nothing behind for the harvest.
  drop(fut);
  assert_eq!(driver.live_slot_cnt(), 0, "the completed slot must be free");
  assert_eq!(driver.orphan_cnt(), 0, "a finished future owns no slot");
}

/// Payload that records where and on which thread it was dropped.
struct DropProbe {
  /// Drops observed so far.
  drop_cnt: Rc<Cell<usize>>,
  /// Thread that created the payload.
  owner: ThreadId,
  /// Whether the last drop ran on the owning thread.
  on_owner: Rc<Cell<bool>>,
}

impl DropProbe {
  /// Creates a probe that reports into the shared counters.
  fn new(drop_cnt: &Rc<Cell<usize>>, on_owner: &Rc<Cell<bool>>) -> Self {
    Self {
      drop_cnt: Rc::clone(drop_cnt),
      owner: thread::current().id(),
      on_owner: Rc::clone(on_owner),
    }
  }
}

impl Drop for DropProbe {
  fn drop(&mut self) {
    self.drop_cnt.set(self.drop_cnt.get() + 1);
    self.on_owner.set(thread::current().id() == self.owner);
  }
}

#[test]
fn abandoned_nop_returns_payload_to_owning_thread() {
  let (driver, _wake) = WinDriver::new(&DriverCfg::new()).expect("create the Windows driver");
  let drop_cnt = Rc::new(Cell::new(0));
  let on_owner = Rc::new(Cell::new(false));
  let fut = driver.nop_with_buf(DropProbe::new(&drop_cnt, &on_owner));
  assert_eq!(
    driver.live_slot_cnt(),
    1,
    "the future must reserve its slot before it is polled"
  );

  // The completion is already queued, so dropping the future orphans the slot
  // instead of freeing it under the kernel.
  drop(fut);
  assert_eq!(
    driver.orphan_cnt(),
    1,
    "the drop must hand the slot to the orphan table"
  );
  assert_eq!(
    drop_cnt.get(),
    0,
    "the payload must wait for the completion"
  );

  let deadline = Instant::now() + TEST_TIMEOUT;
  while driver.orphan_cnt() != 0 {
    assert!(
      Instant::now() < deadline,
      "the orphaned completion must be harvested"
    );
    driver
      .submit_wait(Some(ARM_WAIT))
      .expect("harvest the orphaned completion");
  }
  assert_eq!(
    driver.live_slot_cnt(),
    0,
    "the harvest must release the orphaned slot"
  );
  assert_eq!(
    drop_cnt.get(),
    1,
    "the payload must be dropped exactly once"
  );
  assert!(
    on_owner.get(),
    "the payload must be dropped on the thread that created it"
  );
}

#[test]
fn driver_drop_drains_queued_orphan() {
  let drop_cnt = Rc::new(Cell::new(0));
  let on_owner = Rc::new(Cell::new(false));
  {
    let (driver, _wake) = WinDriver::new(&DriverCfg::new()).expect("create the Windows driver");
    let fut = driver.nop_with_buf(DropProbe::new(&drop_cnt, &on_owner));
    drop(fut);
    assert_eq!(driver.orphan_cnt(), 1, "the drop must orphan the slot");
    // The driver drop has to pump the port until the queued completion releases
    // the payload, because the kernel still references the inline overlay.
    drop(driver);
  }
  assert_eq!(
    drop_cnt.get(),
    1,
    "dropping the driver must drain the queued orphan"
  );
  assert!(
    on_owner.get(),
    "the drain must run on the thread that owns the payload"
  );
}

/// Auxiliary source that reports a fixed number of items per drain.
struct TestAux {
  /// Number of drains this hook observed.
  drain_cnt: Rc<Cell<usize>>,
}

impl AuxDrain for TestAux {
  fn drain(&self) -> usize {
    self.drain_cnt.set(self.drain_cnt.get() + 1);
    AUX_ITEM_CNT
  }
}

#[test]
fn aux_drain_flush_and_raw_handle() {
  let (driver, _wake) = WinDriver::new(&DriverCfg::new()).expect("create the Windows driver");
  assert_eq!(
    driver.raw_poll_handle(),
    Some(driver.iocp_raw() as usize),
    "the loop exposes its completion port"
  );

  let drain_cnt = Rc::new(Cell::new(0));
  let hook: Rc<dyn AuxDrain> = Rc::new(TestAux {
    drain_cnt: Rc::clone(&drain_cnt),
  });
  driver.register_aux_drain(Rc::downgrade(&hook));

  // A flush drains the hook without handing anything to the kernel.
  assert_eq!(driver.flush_submit().expect("flush the loop"), 0);
  assert_eq!(drain_cnt.get(), 1, "the flush must run the hook");

  // A zero-timeout turn with nothing in flight drains its aux once and returns
  // without touching the port, because no completion can be pending.
  let done = driver
    .submit_wait(Some(Duration::ZERO))
    .expect("run a non-blocking turn");
  assert_eq!(done, AUX_ITEM_CNT, "the turn drains the hook once");
  assert_eq!(drain_cnt.get(), 2, "the turn must run the hook once");

  // With an operation in flight the turn harvests the port and drains aux a
  // second time, so both drains of the turn count their items.
  let mut cx = Context::from_waker(Waker::noop());
  let mut nop = Box::pin(driver.nop_with_buf(()));
  assert!(nop.as_mut().poll(&mut cx).is_pending(), "the nop must wait");
  let done = driver
    .submit_wait(Some(Duration::ZERO))
    .expect("run a non-blocking turn");
  assert_eq!(
    done,
    AUX_ITEM_CNT * 2 + 1,
    "both drains of the turn plus the harvested nop count"
  );
  assert_eq!(drain_cnt.get(), 4, "the hook ran on every drain");
  assert!(nop.as_mut().poll(&mut cx).is_ready(), "the nop completed");
  drop(nop);
  assert_eq!(driver.live_slot_cnt(), 0, "the nop slot is released");

  // A dead hook is pruned instead of being kept for the life of the loop.
  drop(hook);
  driver.reclaim_idle();
  assert_eq!(driver.flush_submit().expect("flush the loop"), 0);
  assert_eq!(drain_cnt.get(), 4, "a dead hook must not run again");
}

/// Completion key the loop uses for a record it posted itself.
const RECORD_KEY: usize = 0;

/// Fake status a foreign overlapped record carries.
const FOREIGN_STATUS: usize = 0xDEAD;

/// Stack storage that gives a foreign `OVERLAPPED` slot alignment plus spare
/// bytes, so a one-byte-shifted pointer still stays inside the allocation.
#[repr(C, align(64))]
struct ForeignOverlay {
  /// Record stored in the completion port by the test.
  ov: OVERLAPPED,
  /// Keeps the shifted pointer in bounds without ever being dereferenced.
  tail: [u8; 64],
}

#[test]
fn foreign_overlapped_is_ignored() {
  let (driver, _wake) = WinDriver::new(&DriverCfg::new()).expect("create the Windows driver");
  let iocp = driver.iocp_raw();
  let mut foreign = ForeignOverlay {
    ov: OVERLAPPED::default(),
    tail: [0; 64],
  };
  foreign.ov.Internal = FOREIGN_STATUS;

  // One aligned record that looks exactly like a slot overlay and one unaligned
  // pointer into the same allocation. Both are posted before the real no-op so
  // the same batch has to reject them and still finish the operation.
  let aligned_ptr = &raw const foreign.ov;
  let unaligned_ptr = aligned_ptr.wrapping_byte_add(1);
  for ptr in [aligned_ptr, unaligned_ptr] {
    // SAFETY: the port is live and a queued completion only stores the pointer;
    // the kernel does not dereference it, and both addresses stay in the
    // allocation until the harvest below.
    let ok = unsafe { PostQueuedCompletionStatus(iocp, 0, RECORD_KEY, ptr) };
    assert_ne!(ok, 0, "posting a foreign completion must succeed");
  }

  let mut cx = Context::from_waker(Waker::noop());
  let mut fut = pin!(driver.nop());
  loop {
    match fut.as_mut().poll(&mut cx) {
      Poll::Ready(res) => {
        res.expect("the real no-op must survive the foreign records");
        break;
      }
      Poll::Pending => {
        driver
          .submit_wait(Some(ARM_WAIT))
          .expect("harvest the mixed batch");
      }
    }
  }
  // The foreign records were rejected before any dereference, so their storage
  // is untouched and no slot was leaked.
  assert_eq!(
    foreign.ov.Internal, FOREIGN_STATUS,
    "a foreign record must not be written through"
  );
  assert_eq!(
    foreign.tail, [0; 64],
    "the unaligned foreign record must not be written through"
  );
  assert_eq!(
    driver.live_slot_cnt(),
    0,
    "only the real no-op owned a slot"
  );
  assert_eq!(driver.orphan_cnt(), 0, "a foreign record owns no orphan");
}

#[test]
fn completed_unpolled_nop_drops_payload_at_once() {
  let (driver, _wake) = WinDriver::new(&DriverCfg::new()).expect("create the Windows driver");
  let drop_cnt = Rc::new(Cell::new(0));
  let on_owner = Rc::new(Cell::new(false));
  let fut = driver.nop_with_buf(DropProbe::new(&drop_cnt, &on_owner));
  // Harvest the completion while the future has never been polled.
  driver
    .submit_wait(Some(ARM_WAIT))
    .expect("harvest the unpolled completion");
  assert_eq!(
    driver.live_slot_cnt(),
    1,
    "the unpolled future still owns its completed slot"
  );

  drop(fut);
  assert_eq!(
    drop_cnt.get(),
    1,
    "the payload must drop on the abandoning thread"
  );
  assert!(
    on_owner.get(),
    "the payload must drop on the thread that created it"
  );
  assert_eq!(
    driver.orphan_cnt(),
    0,
    "a completed slot needs no orphan entry"
  );
  assert_eq!(
    driver.live_slot_cnt(),
    0,
    "the completed slot must be freed"
  );
}

/// Waker that only counts how often it is woken.
struct CountWake {
  /// Wakes observed so far.
  wake_cnt: Arc<AtomicUsize>,
}

impl Wake for CountWake {
  fn wake(self: Arc<Self>) {
    self.wake_cnt.fetch_add(1, Ordering::Relaxed);
  }
}

#[test]
fn abandoned_waiting_nop_does_not_wake_registered_waker() {
  let (driver, _wake) = WinDriver::new(&DriverCfg::new()).expect("create the Windows driver");
  let drop_cnt = Rc::new(Cell::new(0));
  let on_owner = Rc::new(Cell::new(false));
  let wake_cnt = Arc::new(AtomicUsize::new(0));
  let waker = Waker::from(Arc::new(CountWake {
    wake_cnt: Arc::clone(&wake_cnt),
  }));
  let mut cx = Context::from_waker(&waker);

  let mut fut = Box::pin(driver.nop_with_buf(DropProbe::new(&drop_cnt, &on_owner)));
  assert!(
    fut.as_mut().poll(&mut cx).is_pending(),
    "the posted no-op must wait for its completion"
  );
  assert_eq!(driver.live_slot_cnt(), 1, "the waiting future owns a slot");

  // Abandoning a waiting future must clear the registered waker instead of
  // waking a future that no longer exists.
  drop(fut);
  assert_eq!(
    driver.orphan_cnt(),
    1,
    "the drop must orphan the waiting slot"
  );
  assert_eq!(
    drop_cnt.get(),
    0,
    "the payload must wait for the completion"
  );

  let deadline = Instant::now() + TEST_TIMEOUT;
  while driver.orphan_cnt() != 0 {
    assert!(
      Instant::now() < deadline,
      "the orphaned completion must be harvested"
    );
    driver
      .submit_wait(Some(ARM_WAIT))
      .expect("harvest the orphaned completion");
  }
  assert_eq!(drop_cnt.get(), 1, "the payload must drop exactly once");
  assert!(
    on_owner.get(),
    "the payload must drop on the thread that created it"
  );
  assert_eq!(
    wake_cnt.load(Ordering::Relaxed),
    0,
    "the abandoned future's waker must not run"
  );
  assert_eq!(driver.orphan_cnt(), 0, "the orphan table must drain");
  assert_eq!(driver.live_slot_cnt(), 0, "the orphaned slot must be freed");
}

/// Runs one posted no-op to completion on the calling thread.
fn run_nop(driver: &WinDriver) {
  let mut cx = Context::from_waker(Waker::noop());
  let mut fut = pin!(driver.nop());
  loop {
    match fut.as_mut().poll(&mut cx) {
      Poll::Ready(res) => {
        res.expect("a re-entrant no-op completes");
        return;
      }
      Poll::Pending => {
        driver
          .submit_wait(Some(ARM_WAIT))
          .expect("harvest the re-entrant no-op");
      }
    }
  }
}

/// Payload whose destructor re-enters the driver from inside a harvest.
struct ReentrantProbe {
  /// Driver the destructor re-enters; the test keeps it alive.
  driver: *const WinDriver,
  /// Drops observed so far.
  drop_cnt: Rc<Cell<usize>>,
  /// Re-entrant no-ops that completed.
  nop_cnt: Rc<Cell<usize>>,
}

impl Drop for ReentrantProbe {
  fn drop(&mut self) {
    self.drop_cnt.set(self.drop_cnt.get() + 1);
    // SAFETY: the driver lives on this thread for the whole test and outlives
    // the payload, which is dropped on that same thread after the harvest
    // released its cell borrow.
    let driver = unsafe { &*self.driver };
    let _ = driver.live_slot_cnt();
    run_nop(driver);
    self.nop_cnt.set(self.nop_cnt.get() + 1);
  }
}

/// Waker that re-enters the driver when a harvest wakes it.
struct ReentrantWake {
  /// Driver the waker re-enters; the test keeps it alive.
  driver: *const WinDriver,
  /// Wakes observed so far.
  wake_cnt: Rc<Cell<usize>>,
}

// SAFETY: the test creates this waker, its driver and its futures on one
// thread and never moves any of them across a thread boundary, so the raw
// pointer is only dereferenced on the thread that owns the driver.
unsafe impl Send for ReentrantWake {}
// SAFETY: same argument as the `Send` impl above.
unsafe impl Sync for ReentrantWake {}

impl Wake for ReentrantWake {
  fn wake(self: Arc<Self>) {
    self.wake_cnt.set(self.wake_cnt.get() + 1);
    // SAFETY: the waker only runs on the driver's thread while the driver is
    // alive, and a harvest wakes it after releasing the cell borrow.
    let driver = unsafe { &*self.driver };
    let _ = driver.live_slot_cnt();
    run_nop(driver);
  }
}

#[test]
fn reentrant_drop_and_wake_do_not_borrow_panic() {
  let (driver, _wake) = WinDriver::new(&DriverCfg::new()).expect("create the Windows driver");

  // A payload dropped by a harvest re-enters the driver and finishes a no-op.
  let drop_cnt = Rc::new(Cell::new(0));
  let nop_cnt = Rc::new(Cell::new(0));
  let fut = driver.nop_with_buf(ReentrantProbe {
    driver: Rc::as_ptr(&driver),
    drop_cnt: Rc::clone(&drop_cnt),
    nop_cnt: Rc::clone(&nop_cnt),
  });
  // Abandon it unpolled so the payload is dropped by the harvest, not by the
  // future's own destructor.
  drop(fut);
  assert_eq!(driver.orphan_cnt(), 1, "the drop must orphan the slot");
  while driver.orphan_cnt() != 0 {
    driver
      .submit_wait(Some(ARM_WAIT))
      .expect("harvest the re-entrant payload");
  }
  assert_eq!(drop_cnt.get(), 1, "the payload must drop exactly once");
  assert_eq!(nop_cnt.get(), 1, "the payload must finish its no-op");

  // A woken future re-enters the driver from inside the wake pass.
  let wake_cnt = Rc::new(Cell::new(0));
  let waker = Waker::from(Arc::new(ReentrantWake {
    driver: Rc::as_ptr(&driver),
    wake_cnt: Rc::clone(&wake_cnt),
  }));
  let mut cx = Context::from_waker(&waker);
  let mut waiting = pin!(driver.nop());
  assert!(
    waiting.as_mut().poll(&mut cx).is_pending(),
    "the posted no-op must wait for its completion"
  );
  driver
    .submit_wait(Some(ARM_WAIT))
    .expect("harvest the waiting no-op");
  assert_eq!(wake_cnt.get(), 1, "the registered waker must run");
  assert!(
    matches!(waiting.as_mut().poll(&mut cx), Poll::Ready(Ok(()))),
    "the waiting no-op must complete after the re-entrant wake"
  );
  assert_eq!(
    driver.live_slot_cnt(),
    0,
    "every re-entrant no-op must finish"
  );
  assert_eq!(driver.orphan_cnt(), 0, "the orphan table must stay empty");
}

#[test]
fn zero_timeout_turn_stays_awake() {
  let (driver, wake) = WinDriver::new(&DriverCfg::new()).expect("create the Windows driver");
  // A non-blocking turn never sleeps, so it must leave the loop in the awake
  // state and a racing sender must not reach the kernel.
  driver
    .submit_wait(Some(Duration::ZERO))
    .expect("run a non-blocking turn");
  wake.wake().expect("wake the running loop");
  assert_eq!(
    wake.post_cnt(),
    0,
    "a non-blocking turn must leave the loop awake"
  );
}

#[test]
fn zero_timeout_turn_keeps_a_pending_notification() {
  let (driver, wake) = WinDriver::new(&DriverCfg::new()).expect("create the Windows driver");
  // A wake against a running loop only raises the `NOTIFIED` bit, so the record
  // waits in the flag without a kernel post.
  wake.wake().expect("wake the running loop");
  assert_eq!(
    wake.post_cnt(),
    0,
    "a running loop must absorb the wake in user space"
  );
  // A zero-timeout turn must not rewrite the flag: doing so would clear the
  // pending bit and park the next blocking turn for its full timeout. A turn
  // that keeps the bit turns that wait into an immediate scan, so the elapsed
  // time is the observable stand-in for the store count.
  driver
    .submit_wait(Some(Duration::ZERO))
    .expect("run a non-blocking turn");
  let started = Instant::now();
  let done = driver
    .submit_wait(Some(TEST_TIMEOUT))
    .expect("consume the pending notification");
  assert_eq!(done, 0, "the pending wake carried no completion");
  assert!(
    started.elapsed() < TEST_TIMEOUT / 2,
    "a surviving notification must keep the next turn out of the kernel"
  );
  assert_eq!(wake.post_cnt(), 0, "no sender may reach the kernel");
  assert_eq!(
    driver.wake_event_cnt(),
    0,
    "the port carried no wake record"
  );
}
