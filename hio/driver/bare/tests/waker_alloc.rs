//! Steady-state allocation check for completion reaping and signal delivery.
//!
//! A counting global allocator wraps the driver. After one warm-up round the
//! per-turn waker scratch must be reused, so 64 rounds that each deliver a
//! completion, a signal bit and a `submit_wait` perform zero heap allocations.

#![cfg(all(feature = "signal", feature = "net"))]
#![expect(
  clippy::disallowed_types,
  reason = "host simulator test harness protects shared ring/hook state with Mutex"
)]

use std::{
  alloc::{GlobalAlloc, Layout, System},
  future::Future,
  pin::{Pin, pin},
  sync::{
    Arc, Mutex,
    atomic::{AtomicBool, AtomicU16, AtomicUsize, Ordering},
  },
  task::{Context, Poll, Wake, Waker},
  time::Duration,
};

use hio_bare::{BareDoneItem, BareDriver, BarePlatHook, BareSignalHook};
use hio_trait::{CoreId, DriverCfg, IoDriver, SignalDriver, SignalKind, SignalSet};

/// Number of measured rounds.
const ROUNDS: usize = 64;

/// Whether the allocator currently counts calls.
static MEASURING: AtomicBool = AtomicBool::new(false);

/// Allocation calls observed while [`MEASURING`] is set.
static ALLOC_CNT: AtomicUsize = AtomicUsize::new(0);

/// Pass-through allocator that counts allocations during the measured window.
struct CountingAlloc;

impl CountingAlloc {
  /// Counts one allocation call when the window is open.
  #[inline]
  fn note() {
    if MEASURING.load(Ordering::Relaxed) {
      ALLOC_CNT.fetch_add(1, Ordering::Relaxed);
    }
  }
}

// SAFETY: every method forwards to `System` with the caller's contract intact,
// and the counter is a relaxed atomic with no allocator interaction.
unsafe impl GlobalAlloc for CountingAlloc {
  unsafe fn alloc(&self, layout: Layout) -> *mut u8 {
    Self::note();
    // SAFETY: the allocator contract of `layout` is forwarded unchanged.
    unsafe { System.alloc(layout) }
  }

  unsafe fn alloc_zeroed(&self, layout: Layout) -> *mut u8 {
    Self::note();
    // SAFETY: the allocator contract of `layout` is forwarded unchanged.
    unsafe { System.alloc_zeroed(layout) }
  }

  unsafe fn realloc(&self, ptr: *mut u8, layout: Layout, new_size: usize) -> *mut u8 {
    Self::note();
    // SAFETY: `ptr`, `layout` and `new_size` follow the allocator contract.
    unsafe { System.realloc(ptr, layout, new_size) }
  }

  unsafe fn dealloc(&self, ptr: *mut u8, layout: Layout) {
    // SAFETY: the pointer and layout come from a matching allocation.
    unsafe { System.dealloc(ptr, layout) }
  }
}

#[global_allocator]
static ALLOC: CountingAlloc = CountingAlloc;

/// Completion ring shared between the test and the platform hook.
type DoneQueue = Arc<Mutex<Vec<BareDoneItem>>>;

/// Board stand-in with an empty completion ring fed by the test.
struct TestPlat {
  net_done_li: DoneQueue,
}

impl BarePlatHook for TestPlat {
  fn now_ns(&self) -> u64 {
    0
  }

  fn long_sleep_wfi(&self, _core: CoreId, _until_ns: Option<u64>) {}

  fn ipi_wake(&self, _core: CoreId) {}

  fn reap_blk_done_li(&self, _out_li: &mut [BareDoneItem]) -> usize {
    0
  }

  fn reap_net_done_li(&self, out_li: &mut [BareDoneItem]) -> usize {
    let mut queue = self
      .net_done_li
      .lock()
      .unwrap_or_else(|poison| poison.into_inner());
    let n = queue.len().min(out_li.len());
    for (dst, item) in out_li.iter_mut().zip(queue.drain(..n)) {
      *dst = item;
    }
    n
  }
}

/// Board signal bitmap fed by the test.
struct TestSignal {
  pending: Arc<AtomicU16>,
}

impl BareSignalHook for TestSignal {
  fn take_pending(&self) -> SignalSet {
    SignalSet::from_raw(self.pending.swap(0, Ordering::SeqCst))
  }
}

/// Counts how many times the driver raised this waker.
struct WakeCnt(AtomicUsize);

impl Wake for WakeCnt {
  fn wake(self: Arc<Self>) {
    self.0.fetch_add(1, Ordering::SeqCst);
  }

  fn wake_by_ref(self: &Arc<Self>) {
    self.0.fetch_add(1, Ordering::SeqCst);
  }
}

fn poll_fut<F: Future>(fut: Pin<&mut F>, waker: &Waker) -> Poll<F::Output> {
  let mut cx = Context::from_waker(waker);
  fut.poll(&mut cx)
}

#[test]
fn steady_state_turn_allocates_nothing() {
  let net_done_li: DoneQueue = Arc::default();
  let pending = Arc::new(AtomicU16::new(0));
  let driver = BareDriver::new(
    &DriverCfg::new(),
    TestPlat {
      net_done_li: Arc::clone(&net_done_li),
    },
  )
  .expect("driver")
  .0;
  let hook = Box::into_raw(Box::new(TestSignal {
    pending: Arc::clone(&pending),
  }));
  // SAFETY: the pointer comes from `Box::into_raw`, and the box stays alive
  // until the driver, the only holder of the reference, is dropped below.
  driver.set_signal_hook(unsafe { &*hook });
  let sig = driver
    .signal_open(SignalSet::from_kind(SignalKind::Interrupt))
    .expect("signal open");

  let cnt = Arc::new(WakeCnt(AtomicUsize::new(0)));
  let waker = Waker::from(Arc::clone(&cnt));

  // One warm-up round grows the reused buffers and the completion ring.
  for _ in 0..=ROUNDS {
    let mut fut = pin!(driver.signal_next(&sig));
    assert!(poll_fut(fut.as_mut(), &waker).is_pending());
    net_done_li
      .lock()
      .unwrap_or_else(|poison| poison.into_inner())
      .push(BareDoneItem {
        slot_key: u64::MAX,
        res: 0,
        flag: 0,
      });
    pending.store(SignalKind::Interrupt.bit(), Ordering::SeqCst);
    let first = cnt.0.load(Ordering::SeqCst) == 0;
    if !first {
      // Every steady-state round must reuse the loop waker scratch.
      MEASURING.store(true, Ordering::Relaxed);
    }
    let reaped = driver
      .submit_wait(Some(Duration::ZERO))
      .expect("submit wait");
    if !first {
      MEASURING.store(false, Ordering::Relaxed);
    }
    // The latched signal watch counts as one progress unit.
    assert_eq!(reaped, 1);
    match poll_fut(fut.as_mut(), &waker) {
      Poll::Ready(Ok(kind)) => assert_eq!(kind, SignalKind::Interrupt),
      _ => panic!("signal delivery did not latch"),
    }
  }

  assert_eq!(
    ALLOC_CNT.load(Ordering::Relaxed),
    0,
    "the steady-state turn allocated"
  );
  assert_eq!(cnt.0.load(Ordering::SeqCst), ROUNDS + 1);
  assert_eq!(driver.stale_cnt(), ROUNDS + 1);
  driver.signal_close(sig).expect("signal close");
  // The hook takes a `'static` reference, so the box was leaked on purpose; the
  // driver no longer references it, so reclaim it to keep the leak checker
  // meaningful under Miri.
  drop(driver);
  // SAFETY: `hook` is the original `Box::into_raw` pointer, the driver has been
  // dropped, and nothing else holds a reference to the allocation.
  drop(unsafe { Box::from_raw(hook) });
}
