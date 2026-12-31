//! Wake-protocol tests for cross-thread producers and consumers, which must
//! never lose a wake under either Dekker-edge protocol. `*_async` constructors
//! pick the protocol the platform can run fence free (see
//! [`hio_queue::barrier::light_barrier_free`]), and `build_sc` forces the SC
//! variant, so both are exercised. The parking-heavy shapes here (tiny bound,
//! one blocking poll per message, multi-producer fan-in) are exactly the ones
//! whose lost-wakeup window each protocol closes.

#![expect(
  clippy::disallowed_methods,
  reason = "the tests drive real producer and consumer threads across cores"
)]
use core::{
  future::Future,
  pin::{Pin, pin},
  task::{Context, Poll, Waker},
};
use std::{
  sync::{
    Arc,
    atomic::{AtomicUsize, Ordering},
  },
  task::Wake,
  thread,
  time::{Duration, Instant},
};

use hio_chan::{
  AsyncRx, AsyncTx, Flavor, FlavorNew, MAsyncTx, Multiplex, RecvErr, RecvFut, Select, SelectMode,
  SendErr, SendFut, Tx, mpmc, mpsc, spsc,
};

/// Iterations per round; enough park/wake pairs to expose a missing fence.
/// Miri interprets every instruction, so the volume collapses under it while
/// keeping the same park/wake shapes.
#[cfg(not(miri))]
const ROUND_MSG_CNT: u64 = 2_000;
#[cfg(miri)]
const ROUND_MSG_CNT: u64 = 32;
/// Round count driving the total message volume.
#[cfg(not(miri))]
const ROUND_CNT: u64 = 8;
#[cfg(miri)]
const ROUND_CNT: u64 = 2;

/// Builds a waker whose wake is a no-op: a pending poll then only progresses
/// through `yield_now`, so this pins item visibility and the arm/recheck path
/// rather than wake delivery. A wake missed by a *parked* task is covered by the
/// real-waker [`drive`] tests below.
/// Drives a `RecvFut` to completion by polling with a noop waker and yielding
/// between pending polls.
fn poll_recv<F: Flavor>(mut fut: Pin<&mut RecvFut<'_, F>>) -> Result<F::Item, RecvErr> {
  let waker = Waker::noop();
  let mut cx = Context::from_waker(waker);
  loop {
    match fut.as_mut().poll(&mut cx) {
      Poll::Ready(res) => return res,
      Poll::Pending => thread::yield_now(),
    }
  }
}

/// Drives a `SendFut` to completion the same way.
fn poll_send<F: Flavor>(mut fut: Pin<&mut SendFut<'_, F>>) -> Result<(), SendErr<F::Item>> {
  let waker = Waker::noop();
  let mut cx = Context::from_waker(waker);
  loop {
    match fut.as_mut().poll(&mut cx) {
      Poll::Ready(res) => return res,
      Poll::Pending => thread::yield_now(),
    }
  }
}

// Miri's strict provenance rejects the integer-to-pointer casts in
// `parking_lot`'s contended word lock, which `MultiWait` reaches as soon as two
// threads park concurrently. The real-target run covers this protocol.
#[cfg_attr(miri, ignore = "parking_lot word lock uses int-to-ptr casts")]
#[test]
fn sc_forced_spsc_cross_thread_park_every_message() {
  // Forces the symmetric protocol even where `*_async` would pick the
  // asymmetric pair, so the SC Dekker edges stay covered on every host.
  type ScPair = (AsyncTx<spsc::Ring<u64>>, AsyncRx<spsc::Ring<u64>>);
  let (mut tx, mut rx): ScPair = spsc::build_sc(<spsc::Ring<u64> as FlavorNew>::new(2), true, true);
  let consumer = thread::spawn(move || {
    let mut sum = 0_u64;
    for _ in 0..ROUND_CNT * ROUND_MSG_CNT {
      sum += poll_recv(pin!(rx.recv())).expect("spsc recv closed");
    }
    sum
  });
  for i in 0..ROUND_CNT * ROUND_MSG_CNT {
    poll_send(pin!(tx.send(i))).expect("spsc send closed");
  }
  let sum = consumer.join().expect("consumer panicked");
  let cnt = ROUND_CNT * ROUND_MSG_CNT;
  assert_eq!(sum, cnt * (cnt - 1) / 2, "spsc lost messages");
}

// Miri's strict provenance rejects the integer-to-pointer casts in
// `parking_lot`'s contended word lock, which `MultiWait` reaches as soon as two
// threads park concurrently. The real-target run covers this protocol.
#[cfg_attr(miri, ignore = "parking_lot word lock uses int-to-ptr casts")]
#[test]
fn sc_async_spsc_cross_thread_park_every_message() {
  let (mut tx, mut rx) = spsc::bounded_async::<u64>(2);
  let consumer = thread::spawn(move || {
    let mut sum = 0_u64;
    for _ in 0..ROUND_CNT * ROUND_MSG_CNT {
      sum += poll_recv(pin!(rx.recv())).expect("spsc recv closed");
    }
    sum
  });
  for i in 0..ROUND_CNT * ROUND_MSG_CNT {
    poll_send(pin!(tx.send(i))).expect("spsc send closed");
  }
  let sum = consumer.join().expect("consumer panicked");
  let cnt = ROUND_CNT * ROUND_MSG_CNT;
  assert_eq!(sum, cnt * (cnt - 1) / 2, "spsc lost messages");
}

// Miri's strict provenance rejects the integer-to-pointer casts in
// `parking_lot`'s contended word lock, which `MultiWait` reaches as soon as two
// threads park concurrently. The real-target run covers this protocol.
#[cfg_attr(miri, ignore = "parking_lot word lock uses int-to-ptr casts")]
#[test]
fn sc_async_mpsc_cross_thread_park_every_message() {
  const PROD_CNT: usize = 4;
  let (tx, mut rx) = mpsc::bounded_async::<u64>(2);
  let per_prod = ROUND_CNT * ROUND_MSG_CNT / PROD_CNT as u64;
  let mut thread_li = Vec::new();
  for _ in 0..PROD_CNT {
    let tx = tx.clone();
    thread_li.push(thread::spawn(move || {
      for i in 0..per_prod {
        poll_send(pin!(tx.send(i))).expect("mpsc send closed");
      }
    }));
  }
  drop(tx);
  let consumer = thread::spawn(move || {
    let mut cnt = 0_u64;
    let mut sum = 0_u64;
    while let Ok(v) = poll_recv(pin!(rx.recv())) {
      sum += v;
      cnt += 1;
    }
    (cnt, sum)
  });
  for handle in thread_li {
    handle.join().expect("producer panicked");
  }
  let (cnt, sum) = consumer.join().expect("consumer panicked");
  assert_eq!(cnt, per_prod * PROD_CNT as u64, "mpsc lost messages");
  let expect = PROD_CNT as u64 * (per_prod * (per_prod - 1) / 2);
  assert_eq!(sum, expect, "mpsc checksum drift");
}

// Miri's strict provenance rejects the integer-to-pointer casts in
// `parking_lot`'s contended word lock, which `MultiWait` reaches as soon as two
// threads park concurrently. The real-target run covers this protocol.
#[cfg_attr(miri, ignore = "parking_lot word lock uses int-to-ptr casts")]
#[test]
fn sc_async_mpmc_cross_thread_park_every_message() {
  const PROD_CNT: usize = 4;
  let (tx, rx) = mpmc::bounded_async::<u64>(2);
  let per_prod = ROUND_CNT * ROUND_MSG_CNT / PROD_CNT as u64;
  let mut thread_li = Vec::new();
  for _ in 0..PROD_CNT {
    let tx = tx.clone();
    thread_li.push(thread::spawn(move || {
      for i in 0..per_prod {
        poll_send(pin!(tx.send(i))).expect("mpsc send closed");
      }
    }));
  }
  drop(tx);
  let mut cons_li = Vec::new();
  for _ in 0..2 {
    let rx = rx.clone();
    cons_li.push(thread::spawn(move || {
      let mut sum = 0_u64;
      let mut cnt = 0_u64;
      loop {
        match poll_recv(pin!(rx.recv())) {
          Ok(v) => {
            sum += v;
            cnt += 1;
          }
          Err(_) => break,
        }
      }
      (cnt, sum)
    }));
  }
  for handle in thread_li {
    handle.join().expect("producer panicked");
  }
  let (cnt, sum): (u64, u64) = cons_li
    .into_iter()
    .map(|handle| handle.join().expect("consumer panicked"))
    .fold((0, 0), |(a_cnt, a_sum), (c_cnt, c_sum)| {
      (a_cnt + c_cnt, a_sum + c_sum)
    });
  let expect = PROD_CNT as u64 * (per_prod * (per_prod - 1) / 2);
  assert_eq!(cnt, per_prod * PROD_CNT as u64, "mpmc lost messages");
  assert_eq!(sum, expect, "mpmc checksum drift");
}

/// Real thread waker: `drive` parks between polls, so a wake that never arrives
/// shows up as an expired budget instead of a silently re-polled future.
struct ThreadWaker(thread::Thread);

impl Wake for ThreadWaker {
  fn wake(self: Arc<Self>) {
    self.0.unpark();
  }

  fn wake_by_ref(self: &Arc<Self>) {
    self.0.unpark();
  }
}

/// Drives `fut` to completion, parking between polls, and fails once `budget`
/// elapses. Unlike a noop waker plus a yield loop this cannot make progress
/// without the wake protocol delivering a wake, so a lost wakeup fails here.
fn drive<F: Future>(fut: F, budget: Duration) -> F::Output {
  let waker = Waker::from(Arc::new(ThreadWaker(thread::current())));
  let mut cx = Context::from_waker(&waker);
  let start = Instant::now();
  let mut fut = pin!(fut);
  loop {
    if let Poll::Ready(out) = fut.as_mut().poll(&mut cx) {
      return out;
    }
    let rem = budget
      .checked_sub(start.elapsed())
      .expect("lost wakeup: the future never completed within its budget");
    thread::park_timeout(rem);
    // A timeout must not rescue a missing wake by polling the queue again.
    assert!(start.elapsed() < budget, "lost wakeup: park budget expired");
  }
}

/// Pause before each driven-test send, so the selector is already parked when
/// the item is published and a lost wake cannot be hidden by a later poll.
const PROD_PAUSE: Duration = Duration::from_micros(200);

/// Wake budget of a driven wait; generous enough for a loaded host, short enough
/// that a genuine lost wakeup fails the test instead of hanging it.
fn budget() -> Duration {
  Duration::from_secs(if cfg!(miri) { 120 } else { 20 })
}

/// A `Select` that mixes an SC edge with an asymmetric one must arm its own
/// registration with the process-wide flush: the SC producer's per-message
/// `sc_fence` and the asymmetric producer's fence-free probe both have to see
/// the parked selector, so a single `sc_fence` on the selector side would leave
/// the asymmetric channel's readiness bit unpublished on a weakly ordered core.
///
/// Both channels are forced through `build_sc`, so the mix exists on every
/// target (on hosts where the light half is not free every async end is SC).
/// The producers pause before every send, which leaves the selector parked when
/// each publish lands, so the wake has to be delivered instead of being picked
/// up by the next poll.
#[test]
fn select_mixed_protocol_never_loses_a_wake() {
  type Ring = spsc::Ring<u64>;
  let total = if cfg!(miri) { 8u64 } else { 64u64 };
  let (tx_sc, rx_sc) = spsc::build_sc::<Ring, Tx<Ring>, AsyncRx<Ring>>(Ring::new(1), true, true);
  let (tx_as, rx_as) = spsc::build_sc::<Ring, Tx<Ring>, AsyncRx<Ring>>(Ring::new(1), false, false);

  let prod_sc = thread::spawn(move || {
    for i in 0..total {
      thread::sleep(PROD_PAUSE);
      tx_sc.send(i).expect("sc send");
    }
  });
  let prod_as = thread::spawn(move || {
    for i in 0..total {
      thread::sleep(PROD_PAUSE);
      tx_as.send(i).expect("asymmetric send");
    }
  });

  let mut sel = Select::new(SelectMode::Rr);
  let slot_sc = sel.add(&rx_sc).expect("add");
  let slot_as = sel.add(&rx_as).expect("add");
  let (sc_sum, as_sum, cnt) = drive(
    async {
      let (mut sc_sum, mut as_sum, mut cnt) = (0u64, 0u64, 0u64);
      while cnt < 2 * total {
        let tok = sel.select_async().await.expect("select closed early");
        if tok.slot_idx() == slot_sc {
          sc_sum += tok.recv(&rx_sc);
        } else {
          assert_eq!(tok.slot_idx(), slot_as);
          as_sum += tok.recv(&rx_as);
        }
        cnt += 1;
      }
      (sc_sum, as_sum, cnt)
    },
    budget(),
  );
  prod_sc.join().expect("sc producer");
  prod_as.join().expect("asymmetric producer");
  // Each channel is SPSC, so per-channel FIFO is checkable by checksum.
  assert_eq!(cnt, 2 * total, "mixed select lost messages");
  assert_eq!(sc_sum, total * (total - 1) / 2, "sc channel order broke");
  assert_eq!(
    as_sum,
    total * (total - 1) / 2,
    "asymmetric channel order broke"
  );
}

/// A `Multiplex` over streams of different capacities keeps the strictest arm
/// edge: the small stream stays SC while the bulk stream is asymmetric, so the
/// selector must take the flush that both producers' probes pair with.
#[test]
fn multiplex_mixed_capacity_streams_never_lose_a_wake() {
  type Ring = mpsc::Ring<u64>;
  let total = if cfg!(miri) { 8u64 } else { 64u64 };
  let mut mux: Multiplex<Ring> = Multiplex::new();
  let tx_small = mux.bounded_tx(1);
  let tx_big = mux.bounded_tx(64);
  let prod_small = thread::spawn(move || {
    for i in 0..total {
      thread::sleep(PROD_PAUSE);
      tx_small.send(i).expect("small send");
    }
  });
  let prod_big = thread::spawn(move || {
    for i in 0..total {
      thread::sleep(PROD_PAUSE);
      tx_big.send(i).expect("big send");
    }
  });
  let (cnt, sum) = drive(
    async {
      let mut cnt = 0u64;
      let mut sum = 0u64;
      while let Ok(v) = mux.recv_async().await {
        sum += v;
        cnt += 1;
      }
      (cnt, sum)
    },
    budget(),
  );
  prod_small.join().expect("small producer");
  prod_big.join().expect("big producer");
  assert_eq!(cnt, 2 * total, "mixed-capacity multiplex lost messages");
  assert_eq!(
    sum,
    2 * (total * (total - 1) / 2),
    "multiplex checksum drift"
  );
}

/// A `Select` parked on every message with one busy and one idle channel.
///
/// `is_armed()` now tracks "armed and still waiting", so the first wake clears
/// each registry's armed bit and the next park re-arms it. Every eighth send
/// also spuriously unparks the consumer, forcing an empty poll and a re-park
/// inside the same armed future: no message may be lost across that path.
// Miri rejects the int-to-pointer casts in the contended MultiWait word lock.
#[cfg_attr(miri, ignore = "parking_lot word lock uses int-to-ptr casts")]
#[test]
fn select_cross_thread_park_busy_and_idle() {
  let (tx0, rx0) = mpsc::bounded_async::<u64>(1);
  let (tx1, rx1) = mpsc::bounded_async::<u64>(1);
  let mut sel = Select::new(SelectMode::Rr);
  assert_eq!(sel.add(&rx0).expect("add"), 0);
  assert_eq!(sel.add(&rx1).expect("add"), 1);
  let cnt = ROUND_CNT * ROUND_MSG_CNT;
  let consumer_thread = thread::current();
  let producer = thread::spawn(move || {
    for i in 0..cnt {
      poll_send(pin!(tx0.send(i))).expect("select producer send");
      // Spurious wake: the selector must re-arm after polling empty again.
      if i % 8 == 0 {
        consumer_thread.unpark();
      }
    }
  });
  let mut sum = 0_u64;
  for _ in 0..cnt {
    let tok = drive(sel.select_async(), budget()).expect("select closed");
    sum += match tok.slot_idx() {
      0 => tok.recv(&rx0),
      _ => tok.recv(&rx1),
    };
  }
  producer.join().expect("producer panicked");
  drop(tx1);
  assert_eq!(sum, cnt * (cnt - 1) / 2, "select lost messages");
}

/// A `Multiplex` parked on every message with one busy and one idle stream.
// Miri rejects the int-to-pointer casts in the contended MultiWait word lock.
#[cfg_attr(miri, ignore = "parking_lot word lock uses int-to-ptr casts")]
#[test]
fn multiplex_cross_thread_park_busy_and_idle() {
  type Mux = Multiplex<mpsc::Ring<u64>>;
  let mut mux = Mux::new();
  let tx0 = mux.bounded_tx(1);
  let tx1 = mux.bounded_tx(1);
  let cnt = ROUND_CNT * ROUND_MSG_CNT;
  let consumer_thread = thread::current();
  let producer = thread::spawn(move || {
    for i in 0..cnt {
      tx0.send(i).expect("multiplex producer send");
      if i % 8 == 0 {
        consumer_thread.unpark();
      }
    }
  });
  let mut sum = 0_u64;
  for _ in 0..cnt {
    sum += drive(mux.recv_async(), budget()).expect("multiplex closed");
  }
  producer.join().expect("producer panicked");
  drop(tx1);
  assert_eq!(sum, cnt * (cnt - 1) / 2, "multiplex lost messages");
}

/// Tags a value with its producer lane and per-lane sequence number.
#[inline]
fn shard_tag(lane: u64, seq: u64) -> u64 {
  lane * 1_000_000 + seq
}

/// Two producer threads alternate sends on two distinct lanes of the sharded
/// unbounded MPSC queue, which is the only shape that parks on the non-hot lane
/// scan.
///
/// Every receive moves the consumer cursor to the lane that just yielded, so
/// while the consumer parks for the next message its *hot* lane is the drained
/// one and the other lane is a non-hot lane. Each producer waits its turn and
/// then pauses before publishing, which leaves the consumer already parked in
/// the `park_edge` window when the write lands on that non-hot lane. The
/// consumer therefore has to observe the write through
/// `MpscShardSeg::try_pop_final`'s non-hot-lane probe
/// (`MpscSeg::push_cnt`): if that probe misses the claim the producer's waiter
/// probe also misses the registration, and the receive never wakes.
///
/// This is a semantic and stress guard, not a deterministic reproducer. On
/// `x86_64` `sc_edge` is a full `mfence`, so the stale-`Relaxed`-read window
/// cannot be forced from safe code; on `aarch64` without `+rcpc` the same code
/// is the real `STLR -> LDR` window the `Acquire` load closes. The budgeted
/// driver turns a lost wakeup into a failure instead of a hang on every target.
// Miri rejects the int-to-pointer casts in the contended MultiWait word lock.
#[cfg_attr(miri, ignore = "parking_lot word lock uses int-to-ptr casts")]
#[test]
fn shard_alternating_lane_park_never_loses_a_wake() {
  type Seg = mpsc::Seg<u64>;
  let per_lane = if cfg!(miri) { 4u64 } else { 200u64 };
  let total = 2 * per_lane;
  let (tx, mut rx): (MAsyncTx<Seg>, AsyncRx<Seg>) = mpsc::build_sc(Seg::new(0), true, true);
  // Turn token: lane 0 publishes, then lane 1, then lane 0 again.
  let turn = Arc::new(AtomicUsize::new(0));
  let spawn_prod = |lane: usize, tx: MAsyncTx<Seg>| {
    let turn = Arc::clone(&turn);
    thread::spawn(move || {
      for seq in 0..per_lane {
        while turn.load(Ordering::Acquire) != lane {
          thread::yield_now();
        }
        // The consumer re-parks within a few microseconds; pause long enough
        // that the publish lands inside its `park_edge` window.
        thread::sleep(PROD_PAUSE);
        poll_send(pin!(tx.send(shard_tag(lane as u64, seq)))).expect("shard send");
        turn.store(lane ^ 1, Ordering::Release);
      }
    })
  };
  let prod_li = [spawn_prod(0, tx.clone()), spawn_prod(1, tx)];

  let (cnt, seen) = drive(
    async move {
      let mut seen = [0u64; 2];
      let mut cnt = 0u64;
      while let Ok(v) = rx.recv().await {
        let lane = (v / 1_000_000) as usize;
        let seq = v % 1_000_000;
        assert_eq!(seq, seen[lane], "lane {lane} lost FIFO");
        seen[lane] += 1;
        cnt += 1;
      }
      (cnt, seen)
    },
    budget(),
  );
  for h in prod_li {
    h.join().expect("shard producer");
  }
  assert_eq!(cnt, total, "sharded queue lost messages across lanes");
  assert_eq!(seen, [per_lane, per_lane], "per-lane count");
}
