//! Concurrent coalescing wake stress tests for `SlotWake::clear_queued` (`UR6_01`).
#![expect(
  clippy::disallowed_types,
  reason = "cross-thread coalescing Waker stress test requires Arc and AtomicBool"
)]
#![expect(
  clippy::disallowed_methods,
  reason = "cross-thread coalescing Waker stress test requires std::thread::spawn"
)]

use core::{
  future::Future,
  pin::Pin,
  task::{Context, Poll, Waker},
};
use std::{
  pin::pin,
  sync::{
    Arc,
    atomic::{AtomicBool, Ordering},
  },
  task::Wake,
  thread::{self, Thread},
  time::{Duration, Instant},
};

use hio_exec::{join_all, join_wave, try_join_all};

struct ParkState {
  thread: Thread,
  notified: AtomicBool,
}

impl Wake for ParkState {
  fn wake(self: Arc<Self>) {
    self.wake_by_ref();
  }

  fn wake_by_ref(self: &Arc<Self>) {
    self.notified.store(true, Ordering::Release);
    self.thread.unpark();
  }
}

fn block_with_deadline<F: Future>(fut: F, label: &str) -> F::Output {
  let state = Arc::new(ParkState {
    thread: thread::current(),
    notified: AtomicBool::new(false),
  });
  let waker = Waker::from(Arc::clone(&state));
  let mut cx = Context::from_waker(&waker);
  let mut fut = pin!(fut);
  let deadline = Instant::now() + Duration::from_secs(10);
  loop {
    state.notified.store(false, Ordering::Release);
    if let Poll::Ready(out) = fut.as_mut().poll(&mut cx) {
      return out;
    }
    while !state.notified.load(Ordering::Acquire) {
      let rem = deadline.saturating_duration_since(Instant::now());
      assert!(
        !rem.is_zero(),
        "{label}: timed out waiting for coalesced cross-thread wake"
      );
      thread::park_timeout(rem.min(Duration::from_millis(50)));
    }
  }
}

struct CoalescingWakeFut<T> {
  val: Option<T>,
  ready: Arc<AtomicBool>,
  started: bool,
  handle: Option<thread::JoinHandle<()>>,
}

impl<T> CoalescingWakeFut<T> {
  fn new(val: T) -> Self {
    Self {
      val: Some(val),
      ready: Arc::new(AtomicBool::new(false)),
      started: false,
      handle: None,
    }
  }
}

impl<T: Unpin> Future for CoalescingWakeFut<T> {
  type Output = T;

  fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<T> {
    let this = self.get_mut();
    if this.ready.load(Ordering::Acquire)
      && let Some(val) = this.val.take()
    {
      if let Some(h) = this.handle.take() {
        assert!(h.join().is_ok());
      }
      return Poll::Ready(val);
    }
    if !this.started {
      this.started = true;
      let w = cx.waker().clone();
      let ready = Arc::clone(&this.ready);
      this.handle = Some(thread::spawn(move || {
        // Hammer `wake_by_ref` while the executor drains `pop_ready`/`clear_queued`,
        // then publish `ready` right before the final `wake()` so any missing
        // `AcqRel` edge in `clear_queued` would drop the final signal.
        for step in 0..64_u32 {
          w.wake_by_ref();
          if step % 8 == 0 {
            thread::yield_now();
          }
        }
        ready.store(true, Ordering::Release);
        w.wake();
      }));
    }
    Poll::Pending
  }
}

impl<T> Drop for CoalescingWakeFut<T> {
  fn drop(&mut self) {
    if let Some(h) = self.handle.take() {
      assert!(h.join().is_ok());
    }
  }
}

#[test]
fn ur6_01_clear_queued_acqrel_coalescing_wake_stress() {
  const ROUNDS: usize = 40;
  const SLOTS: usize = 16;

  for round in 0..ROUNDS {
    let expected: Vec<usize> = (0..SLOTS).map(|i| round * SLOTS + i).collect();

    let all_futs = expected.iter().copied().map(CoalescingWakeFut::new);
    assert_eq!(
      block_with_deadline(join_all(all_futs), "join_all"),
      expected
    );

    let wave_futs = expected.iter().copied().map(CoalescingWakeFut::new);
    assert_eq!(
      block_with_deadline(join_wave(wave_futs, 4), "join_wave"),
      expected
    );

    let try_futs = expected
      .iter()
      .copied()
      .map(|v| CoalescingWakeFut::new(Ok::<usize, ()>(v)));
    assert_eq!(
      block_with_deadline(try_join_all(try_futs), "try_join_all"),
      Ok(expected)
    );
  }
}
