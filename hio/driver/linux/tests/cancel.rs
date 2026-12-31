#![cfg(all(target_os = "linux", feature = "uring"))]
#![cfg(not(miri))]

//! Wake, cancellation and orphan-reclaim integration test for the Linux loop.

#![expect(
  clippy::disallowed_macros,
  reason = "the test binary reports skipped platform cases on stderr"
)]
#![expect(
  clippy::disallowed_methods,
  reason = "the test crosses a real thread boundary to exercise the cross-core wake and process path"
)]
pub mod support;

use std::{
  cell::Cell,
  future::Future,
  pin::{Pin, pin},
  rc::Rc,
  sync::{
    Arc,
    atomic::{AtomicUsize, Ordering},
    mpsc,
  },
  task::{Context, Poll, Waker},
  thread,
  time::{Duration, Instant},
};

use hio_linux::{LinuxBackend, LinuxDriver, LinuxWake};
use hio_trait::{CoreId, DriverCfg, IoBuf, IoDriver, RemoteWake};
use hio_uring::op_code;
use support::{try_driver_with_wake, try_uring, uring};

/// Upper bound for one wake round.
const WAKE_WAIT: Duration = Duration::from_secs(5);

/// Polls `fut` until it resolves, bounded by `limit`.
fn resolve<F: Future>(driver: &LinuxDriver, mut fut: Pin<&mut F>, limit: Duration) -> F::Output {
  let mut cx = Context::from_waker(Waker::noop());
  let deadline = Instant::now() + limit;
  loop {
    if let Poll::Ready(out) = fut.as_mut().poll(&mut cx) {
      return out;
    }
    assert!(Instant::now() < deadline, "operation did not resolve");
    driver
      .submit_wait(Some(Duration::from_millis(5)))
      .expect("wait failed");
  }
}

/// Buffer that counts its own destruction.
///
/// The owner token wraps the whole value in a box, so the orphan path releases
/// the counter exactly when the runtime releases the buffer.
struct TrackBuf {
  /// Payload the kernel never writes, but that keeps a live allocation.
  data: Box<[u8; 4]>,
  /// Shared drop counter.
  drop_cnt: Rc<Cell<usize>>,
}

impl TrackBuf {
  /// Builds one tracked buffer.
  fn new(drop_cnt: Rc<Cell<usize>>) -> Self {
    Self {
      data: Box::new([0u8; 4]),
      drop_cnt,
    }
  }
}

impl Drop for TrackBuf {
  fn drop(&mut self) {
    self.drop_cnt.set(self.drop_cnt.get() + 1);
  }
}

// SAFETY: the payload address stays inside the inner box for the whole life of
// the value, and the owner token keeps the value itself alive.
unsafe impl IoBuf for TrackBuf {
  type Raw = Box<TrackBuf>;

  #[inline]
  fn as_init(&self) -> &[u8] {
    self.data.as_slice()
  }

  fn into_raw(self) -> (Self::Raw, *const u8, usize) {
    let len = self.data.len();
    let head = self.data.as_ptr();
    (Box::new(self), head, len)
  }

  /// # Safety
  /// Inherits the contract of the corresponding trait method.
  unsafe fn from_raw(raw: Self::Raw) -> Self {
    *raw
  }
}

/// Ordinary operating-system thread repeatedly wakes a sleeping loop.
#[expect(
  clippy::disallowed_types,
  reason = "the external thread shares the round counter"
)]
#[test]
fn external_thread_wake_storm() {
  const ROUND: usize = 200;
  let Some((driver, wake)) = try_driver_with_wake(LinuxBackend::IoUring, DriverCfg::new()) else {
    return;
  };
  let round = Arc::new(AtomicUsize::new(0));
  let sender_round = Arc::clone(&round);
  let sender = thread::spawn(move || {
    for turn in 1..=ROUND {
      while sender_round.load(Ordering::Acquire) < turn {
        thread::yield_now();
      }
      let pause = Duration::from_micros(((turn * 37) % 200) as u64);
      thread::sleep(pause);
      wake.wake().expect("external wake failed");
    }
  });
  for turn in 1..=ROUND {
    round.store(turn, Ordering::Release);
    let start = Instant::now();
    // The bound turns a lost wake into a failed assertion instead of a hang.
    driver.submit_wait(Some(WAKE_WAIT)).expect("wait failed");
    assert!(
      start.elapsed() < WAKE_WAIT,
      "wake {turn} did not interrupt the wait"
    );
  }
  assert!(
    uring(&driver).event_wake_cnt() > 0,
    "the event descriptor never woke the loop"
  );
  assert_eq!(
    uring(&driver).msg_wake_cnt(),
    0,
    "a plain thread reached the ring message path"
  );
  sender.join().expect("sender thread panicked");
}

/// One core wakes another core while both loops are alive.
#[expect(
  clippy::disallowed_types,
  reason = "the two core loops share the round counter"
)]
#[test]
fn cross_core_msg_ring_wake() {
  const ROUND: usize = 100;
  let round = Arc::new(AtomicUsize::new(0));
  let (wake_tx, wake_rx) = mpsc::channel::<LinuxWake>();
  let target_round = Arc::clone(&round);
  // Only a ring registered on the sending thread can issue MSG_RING.
  let Some(source) = try_uring(DriverCfg::new()) else {
    return;
  };
  let target = thread::spawn(move || {
    let (driver, wake) = LinuxDriver::with_backend(&DriverCfg::new(), LinuxBackend::IoUring)
      .expect("target ring creation failed");
    wake_tx.send(wake).expect("wake channel closed");
    for turn in 1..=ROUND {
      // The target owns the round: publish it before parking, so the sender
      // races a wait that may already be asleep or still arming.
      target_round.store(turn, Ordering::Release);
      let start = Instant::now();
      // The bound turns a lost wake into a failed assertion instead of a hang.
      driver
        .submit_wait(Some(WAKE_WAIT))
        .expect("target wait failed");
      assert!(
        start.elapsed() < WAKE_WAIT,
        "cross-core wake {turn} was lost"
      );
    }
    let msg_wake_cnt = uring(&driver).msg_wake_cnt();
    let event_wake_cnt = uring(&driver).event_wake_cnt();
    println!("cross-core wake counts: msg={msg_wake_cnt} event={event_wake_cnt}");
    if uring(&driver).supports_op(op_code::OP_MSG_RING) {
      // Kernel support must be exercised, not silently replaced by the
      // event-descriptor fallback.
      assert!(
        msg_wake_cnt > 0,
        "MSG_RING wake path never fired despite kernel support"
      );
    }
  });
  let wake = wake_rx.recv().expect("target wake missing");
  for turn in 1..=ROUND {
    // Wait until the target has armed this round before sending its wake.
    // The bound keeps a target that died mid-round a failed assertion rather
    // than a spin that wedges the harness.
    let deadline = Instant::now() + WAKE_WAIT;
    while round.load(Ordering::Acquire) < turn {
      assert!(
        Instant::now() < deadline,
        "target stalled before turn {turn}"
      );
      thread::yield_now();
    }
    // Even turns sleep long enough for a true MSG_RING wake; odd turns stay
    // short so the wake races the target arming its wait (AwakeFlag path).
    let pause = Duration::from_micros(if turn % 2 == 0 {
      300
    } else {
      ((turn * 37) % 120) as u64
    });
    thread::sleep(pause);
    wake
      .wake_from_core(CoreId(0))
      .expect("cross-core wake failed");
  }
  drop(source);
  target.join().expect("target thread panicked");
}

/// Mass cancellation releases every buffer and returns every micro page.
#[test]
fn mass_cancel_and_zero_page_reclaim() {
  const CNT: usize = 256;
  let Some(driver) = try_uring(DriverCfg::new()) else {
    return;
  };
  let drop_cnt = Rc::new(Cell::new(0));
  let mut cx = Context::from_waker(Waker::noop());
  let mut fut_li = Vec::with_capacity(CNT);
  for _ in 0..CNT {
    let buf = TrackBuf::new(Rc::clone(&drop_cnt));
    let mut fut = Box::pin(uring(&driver).timeout_with_buf(Duration::from_secs(30), buf));
    assert!(
      fut.as_mut().poll(&mut cx).is_pending(),
      "a long timeout resolved at once"
    );
    fut_li.push(fut);
  }
  assert_eq!(driver.live_slot_cnt(), CNT);
  assert!(
    uring(&driver).live_page_cnt() >= 4,
    "one page per 64 slots expected"
  );

  drop(fut_li);
  let deadline = Instant::now() + WAKE_WAIT;
  while driver.live_slot_cnt() > 0 && Instant::now() < deadline {
    driver
      .submit_wait(Some(Duration::from_millis(5)))
      .expect("wait failed");
  }
  assert_eq!(
    driver.live_slot_cnt(),
    0,
    "orphaned slots were not reclaimed"
  );
  assert_eq!(drop_cnt.get(), CNT, "buffers were not released");

  for _ in 0..25 {
    driver.reclaim_idle();
  }
  assert_eq!(
    uring(&driver).live_page_cnt(),
    0,
    "micro pages were not released"
  );
}

/// The async no-op resolves and a driver drop cleans up an orphan.
#[test]
fn async_nop_and_driver_drop_with_orphan() {
  let Some(driver) = try_uring(DriverCfg::new()) else {
    return;
  };
  {
    let mut nop = pin!(uring(&driver).nop());
    let nop_res = resolve(&driver, nop.as_mut(), WAKE_WAIT);
    assert!(nop_res.is_ok(), "async nop failed: {nop_res:?}");
  }

  let drop_cnt = Rc::new(Cell::new(0));
  let buf = TrackBuf::new(Rc::clone(&drop_cnt));
  let mut cx = Context::from_waker(Waker::noop());
  {
    let mut orphan = pin!(uring(&driver).timeout_with_buf(Duration::from_secs(30), buf));
    assert!(
      orphan.as_mut().poll(&mut cx).is_pending(),
      "a long timeout resolved at once"
    );
  }
  drop(driver);
  assert_eq!(drop_cnt.get(), 1, "the orphan buffer leaked on teardown");
}
