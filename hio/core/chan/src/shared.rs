//! 128B cache-line isolated shared kernel separating hot queues from cold refcounts.

use core::{
  hint::spin_loop,
  mem::{forget, size_of},
  sync::atomic::{AtomicBool, AtomicU8, AtomicUsize, Ordering},
};
use std::{
  sync::Arc,
  thread,
  time::{Duration, Instant},
};

pub(crate) use hio_queue::deadline_after;
use hio_queue::{BackoffCfg, CachePad, RawQueue, backoff::active_cfg, barrier};

use crate::{flavor::Flavor, mpmc, spsc, wait::WaitReg};

/// Wake protocol a freshly built endpoint starts on when its bound does not
/// force the SC protocol.
///
/// The asymmetric pair (`light_barrier` on the hot probe, process-wide
/// `heavy_barrier` on the parking waiter) costs nothing per message where
/// [`barrier::light_barrier_free`] holds, and only the rare park pays the flush.
/// Where it does not hold, the light half is already a `fence(SeqCst)`, so the
/// asymmetric pair would cost the same per message as the SC protocol and add a
/// second fence to the cold path: those targets keep both ends on SC.
///
/// This is the default for every endpoint, blocking or async, because both park
/// on a full or empty queue and both prefer a free hot path over a free park.
#[inline]
pub(crate) fn async_sc() -> bool {
  !barrier::light_barrier_free()
}

/// Largest bound that still defaults to the SC wake protocol.
///
/// Cross-host measurements on Linux (`x86_64`, `aarch64`), macOS, and Windows
/// show symmetric SC (`sc_edge` + zero-extra-fence `sc_fence_after_rmw` on x86)
/// beating asymmetric `heavy_barrier` (`SYS_membarrier` / `FlushProcessWriteBuffers`,
/// ~1.5-2.5 us per park) even at `cap = 100`. Keeping `ASYNC_SC_MAX_BOUND = 256`
/// keeps bounded async channels up to 256 slots on fast SC while leaving
/// bulk-buffered (`cap > 256`) and unbounded channels on asymmetric barriers.
pub(crate) const ASYNC_SC_MAX_BOUND: usize = 256;

/// Wake protocol for a bounded async end of `cap` slots.
///
/// Bulk bounds keep the platform default (no fence per message); handoff-sized
/// bounds force SC so a park-heavy shape never pays the process-wide flush.
#[inline]
pub(crate) fn async_sc_bounded(cap: usize) -> bool {
  cap <= ASYNC_SC_MAX_BOUND || async_sc()
}

/// Wake protocol for an async end, selected from its queue's actual capacity.
///
/// A flavor may ignore the requested bound (unbounded queues report `None`,
/// `One` is always one slot), so callers that hand a capacity hint to
/// `Flavor::new` must read the constructed queue's own `cap()` back instead of
/// reusing the hint. Unbounded ends use [`async_sc`] directly: their park rate
/// follows the message burst per wakeup rather than a bound.
#[inline]
pub(crate) fn async_sc_cap(cap: Option<usize>) -> bool {
  cap.map_or_else(async_sc, async_sc_bounded)
}

/// Wall-clock cap of the cap-1 hand-off yield window, modeled after `kanal`'s signal wait.
pub(crate) const ONE_YIELD_US: u64 = 15;
/// Outer rounds of the cap-1 yield window, each ending with a clock check.
pub(crate) const ONE_YIELD_ROUND_CNT: usize = 2;
/// Yields per outer round of the cap-1 yield window.
pub(crate) const ONE_YIELD_SPIN_CNT: usize = 8;
/// Ladder step count for [`async_spin_try`] before an async waiter registers and parks.
///
/// Six exponential steps (`1 + 2 + 4 + 8 + 16 + 32 = 63` pauses, ~350 ns) catch
/// a rapid cross-core handoff before paying for the registry lock and
/// [`hio_queue::barrier::heavy_barrier`], while still keeping blocked tasks prompt.
pub(crate) const ASYNC_SPIN_STEP: u32 = 6;
/// Short ladder step count (`1 + 2 + 4 + 8 = 15` pauses) for `cap == 1` async channels.
///
/// Cross-core `cap == 1` reply channels (`mpmc::one_async`) commonly wait on
/// microsecond-scale RPC work, so a 255-pause spin burns thousands of cycles
/// before still parking; four short steps catch tight handoffs cheaply.
pub(crate) const ASYNC_SPIN_STEP_ONE: u32 = 4;
/// Pauses one async sender spends on a full ring before registering.
///
/// A cross-thread consumer may have claimed its head and be about to publish
/// the advance, so a few pauses can still rescue a handoff that would
/// otherwise pay a full registration and park. A consumer on this thread
/// cannot publish meanwhile, so [`ChanShared::send_full_spin_step`] drops the
/// pauses entirely; a cross-thread consumer wakes the parked sender through
/// its dequeue anyway.
pub(crate) const SEND_FULL_SPIN_CNT: u32 = 4;

/// Probes `attempt` across `step_cnt` exponential spin steps before parking.
#[inline]
pub(crate) fn async_spin_try<V, R>(
  mut val: V,
  step_cnt: u32,
  mut attempt: impl FnMut(V) -> Result<R, V>,
) -> Result<R, V> {
  for step in 0..step_cnt {
    for _ in 0..(1_u32 << step) {
      spin_loop();
    }
    match attempt(val) {
      Ok(hit) => return Ok(hit),
      Err(returned) => val = returned,
    }
  }
  Err(val)
}

/// Runs the cap-1 hand-off yield window shared by blocking send and receive.
///
/// Cap-1 channels ping-pong with the peer: a short yield window lets it run
/// without paying a futex park/wake pair per item. Only meaningful for
/// `cap == Some(1)`; anything else returns `None` immediately. `probe` runs
/// after every yield and returns `Some(hit)` to end the window early; `None`
/// comes back once the window elapsed without a hit.
#[inline]
pub(crate) fn yield_window<V, H>(
  cap: Option<usize>,
  mut val: V,
  mut probe: impl FnMut(V) -> Result<H, V>,
) -> Result<H, V> {
  if cap != Some(1) {
    return Err(val);
  }
  let until = Instant::now() + Duration::from_micros(ONE_YIELD_US);
  for _ in 0..ONE_YIELD_ROUND_CNT {
    for _ in 0..ONE_YIELD_SPIN_CNT {
      thread::yield_now();
      match probe(val) {
        Ok(hit) => return Ok(hit),
        Err(next) => val = next,
      }
    }
    if Instant::now() >= until {
      return Err(val);
    }
  }
  Err(val)
}

/// Cold endpoint counts and wake-locality hint packed onto one cache line.
///
/// The words are touched only on clone/drop or wake-locality flip, so pairing
/// them keeps the hot queue and wait state lines untouched and costs no extra line.
#[derive(Debug)]
struct EndCnt {
  tx: AtomicUsize,
  rx: AtomicUsize,
  same_core: AtomicBool,
  /// Serializes close-time queue drains once `rx == 0` so single-consumer queues
  /// keep exclusive consumer access across `dec_rx` and racing producers.
  drain_lock: AtomicU8,
  /// `true` for zero-payload shutdown broadcast channels (`NullQueue`) whose
  /// queues never produce items, letting receive slow paths skip spin probes.
  zero_data: bool,
  /// Backoff depths captured at channel construction, so a blocking wait never
  /// re-reads the process-wide configuration word on every wake round.
  cfg: BackoffCfg,
}

/// Shared core owning the lock-free queue, sender/receiver wait registries, and endpoint counts.
pub struct ChanShared<F: Flavor> {
  pub(crate) inner: F,
  /// Sender wait registry. Its own type carries cache-line alignment, and the
  /// zero-sized `DummyWait` needs no padding at all.
  pub(crate) tx_wait: F::TxReg,
  /// Receiver wait registry.
  pub(crate) rx_wait: F::RxReg,
  /// Endpoint counts; written only on `Clone` / `Drop` and read as a close probe.
  end_cnt: CachePad<EndCnt>,
}

impl<F: Flavor> ChanShared<F> {
  /// Creates a shared kernel initialized with `tx_cnt = 1` and `rx_cnt = 1`.
  ///
  /// Both ends start on the platform default wake protocol (`async_sc`).
  pub fn new(inner: F) -> Arc<Self> {
    let sc = async_sc();
    Self::new_sc(inner, sc, sc)
  }

  /// Creates a shared kernel with explicit per-end SC wake-protocol modes.
  ///
  /// `rx_sc` / `tx_sc` select the SC fence pairing per end; the flags must be
  /// decided at construction, because flipping them under concurrent senders
  /// would leave the two Dekker-edge sides on mismatched protocols. Endpoints
  /// converted later via `into_async` / `into_blocking` keep the mode built
  /// here and stay on the asymmetric protocol when this returns `false`.
  pub fn new_sc(inner: F, rx_sc: bool, tx_sc: bool) -> Arc<Self> {
    Self::new_with_flags(inner, rx_sc, tx_sc, false)
  }

  /// Creates a zero-payload shutdown broadcast kernel (`NullQueue`) on the
  /// symmetric SC close protocol, avoiding process-wide `membarrier` flushes
  /// when wait futures park or cancel on `select` loops.
  pub(crate) fn new_null(inner: F) -> Arc<Self> {
    Self::new_with_flags(inner, true, false, true)
  }

  fn new_with_flags(inner: F, rx_sc: bool, tx_sc: bool, zero_data: bool) -> Arc<Self> {
    let mut tx_wait = F::TxReg::default();
    let mut rx_wait = F::RxReg::default();
    rx_wait.set_sc(rx_sc);
    tx_wait.set_sc(tx_sc);
    Arc::new(Self {
      inner,
      tx_wait,
      rx_wait,
      end_cnt: CachePad::new(EndCnt {
        tx: AtomicUsize::new(1),
        rx: AtomicUsize::new(1),
        same_core: AtomicBool::new(false),
        drain_lock: AtomicU8::new(0),
        zero_data,
        cfg: active_cfg(),
      }),
    })
  }

  /// Creates a shared kernel whose two ends both stay on the creating thread.
  ///
  /// Both wake registries enter local mode: the hot publish paths run no
  /// `sc_fence`, the wait-state probe runs no `light_barrier`, and a park skips
  /// the `sc_fence` / `heavy_barrier` registration edge, because a single
  /// thread already orders those operations by program order. The same-thread
  /// hint also collapses the bounded queue's cross-core grace spins.
  ///
  /// This is only sound for endpoints the compiler keeps on one thread, which
  /// the `*_local_async` constructors enforce with a `!Send` marker. A local
  /// kernel is never reachable from another thread: its handles own the only
  /// `Arc` clones and cannot be sent.
  pub fn new_local(inner: F) -> Arc<Self> {
    let sc = async_sc();
    let mut tx_wait = F::TxReg::default();
    let mut rx_wait = F::RxReg::default();
    rx_wait.set_sc(sc);
    tx_wait.set_sc(sc);
    rx_wait.set_local(true);
    tx_wait.set_local(true);
    inner.queue().set_same_core(true);
    Arc::new(Self {
      inner,
      tx_wait,
      rx_wait,
      end_cnt: CachePad::new(EndCnt {
        tx: AtomicUsize::new(1),
        rx: AtomicUsize::new(1),
        same_core: AtomicBool::new(true),
        drain_lock: AtomicU8::new(0),
        zero_data: false,
        cfg: active_cfg(),
      }),
    })
  }

  #[inline]
  pub(crate) fn inc_tx(&self) {
    self.end_cnt.tx.fetch_add(1, Ordering::Relaxed);
  }

  #[inline]
  pub(crate) fn dec_tx(&self) {
    if self.end_cnt.tx.fetch_sub(1, Ordering::AcqRel) == 1 {
      // On symmetric-SC channels (including `Null`), close the Dekker edge
      // between `tx = 0` and `rx_wait.close()` so a concurrently parking
      // waiter either observes `tx == 0` in `is_rx_closed` or is observed and
      // woken by `close()`.
      if !self.is_local() && self.rx_wait.sc() {
        barrier::sc_edge();
      }
      self.rx_wait.close();
    }
  }

  #[inline]
  pub(crate) fn inc_rx(&self) {
    self.end_cnt.rx.fetch_add(1, Ordering::Relaxed);
  }

  #[inline]
  pub(crate) fn dec_rx(&self) {
    if self.end_cnt.rx.fetch_sub(1, Ordering::AcqRel) == 1 {
      self.close_rx_and_drain();
    }
  }

  /// Wakes blocked senders and drains all committed items once the last receiver drops.
  #[cold]
  #[inline(never)]
  fn close_rx_and_drain(&self) {
    self.rx_wait.mark_rx_closed();
    if !self.is_local() {
      // Dekker StoreLoad edge between `RX_CLOSED_BIT` and both `tx_wait.close()`
      // and `drain_after_close()`: symmetric-SC channels pair `sc_edge()` with
      // producers' `sc_probe` / senders' `sc_fence_after_rmw`, avoiding
      // process-wide `heavy_barrier()` on every ephemeral `one_async` drop.
      if F::RxReg::TRACK_WAITER && self.rx_wait.sc() {
        barrier::sc_edge();
      } else {
        barrier::heavy_barrier();
      }
    }
    self.tx_wait.close();
    self.drain_after_close();
  }

  /// Exclusively drains all committed items after every receiver has dropped
  /// using a wait-free active/dirty handoff instead of a spinlock.
  #[cold]
  #[inline(never)]
  fn drain_after_close(&self) {
    const DRAIN_ACTIVE: u8 = 1;
    const DRAIN_DIRTY: u8 = 2;

    struct DrainAbortGuard<'a>(&'a AtomicU8);
    impl Drop for DrainAbortGuard<'_> {
      #[inline]
      fn drop(&mut self) {
        self.0.store(0, Ordering::Release);
      }
    }

    let prev = self
      .end_cnt
      .drain_lock
      .fetch_or(DRAIN_ACTIVE | DRAIN_DIRTY, Ordering::AcqRel);
    if (prev & DRAIN_ACTIVE) != 0 {
      return;
    }

    let guard = DrainAbortGuard(&self.end_cnt.drain_lock);
    loop {
      self
        .end_cnt
        .drain_lock
        .fetch_and(!DRAIN_DIRTY, Ordering::AcqRel);
      // SAFETY: `end_cnt.rx == 0` ensures all receiver handles dropped (and no
      // `WeakRx` can upgrade), while `DRAIN_ACTIVE` guarantees at most one
      // consumer pops at a time with happens-before from the final drop.
      while unsafe { self.inner.queue().try_pop() }.is_some() {}
      if self
        .end_cnt
        .drain_lock
        .compare_exchange(DRAIN_ACTIVE, 0, Ordering::AcqRel, Ordering::Acquire)
        .is_ok()
      {
        forget(guard);
        return;
      }
    }
  }

  /// Post-publish receiver-close fallback when `RxReg::TRACK_WAITER` is false.
  #[inline]
  fn is_tx_closed_post_publish(&self) -> bool {
    if self.is_local() {
      self.end_cnt.rx.load(Ordering::Relaxed) == 0
    } else {
      self.end_cnt.rx.load(Ordering::SeqCst) == 0
    }
  }

  #[inline]
  pub(crate) fn try_inc_tx(&self) -> bool {
    let mut cur = self.end_cnt.tx.load(Ordering::Acquire);
    while cur != 0 {
      match self
        .end_cnt
        .tx
        .compare_exchange_weak(cur, cur + 1, Ordering::AcqRel, Ordering::Acquire)
      {
        Ok(_) => return true,
        Err(next) => cur = next,
      }
    }
    false
  }

  #[inline]
  pub(crate) fn try_inc_rx(&self) -> bool {
    let mut cur = self.end_cnt.rx.load(Ordering::Acquire);
    while cur != 0 {
      match self
        .end_cnt
        .rx
        .compare_exchange_weak(cur, cur + 1, Ordering::AcqRel, Ordering::Acquire)
      {
        Ok(_) => return true,
        Err(next) => cur = next,
      }
    }
    false
  }

  /// Backoff depths captured when this channel was constructed.
  #[inline]
  pub(crate) fn backoff_cfg(&self) -> BackoffCfg {
    self.end_cnt.cfg
  }

  /// Returns `true` when the last observed wake ran on the task's home core.
  #[inline]
  pub(crate) fn is_same_core(&self) -> bool {
    self.end_cnt.same_core.load(Ordering::Relaxed)
  }

  /// `true` when both ends are pinned to one thread (see [`Self::new_local`]).
  #[inline]
  pub(crate) fn is_local(&self) -> bool {
    self.rx_wait.local() || self.tx_wait.local()
  }

  /// `true` when the peer cannot make progress while this task keeps the thread.
  ///
  /// Two independent facts imply it: a `local` (\!`Send`) channel pins both
  /// ends to one thread by construction, and [`Self::is_same_core`] is the
  /// learned hint that the last observed wake ran on this very thread. Both
  /// mean the counterparty runs on this thread, so every pause spent probing
  /// for it delays it instead of catching a cross-thread publish, and the
  /// grace ladders below collapse to zero steps.
  ///
  /// The hint is only a hint: if it is wrong (a peer moved to another thread)
  /// the cost is one extra registered park until the next wake flips it back,
  /// never a lost wake. Every caller still re-probes the queue under the
  /// registration and the wake protocol is unchanged.
  #[inline]
  pub(crate) fn peer_on_this_thread(&self) -> bool {
    self.is_local() || self.is_same_core()
  }

  /// Updates the wake-locality hint only when the observed locality flips.
  ///
  /// A flip to same-thread also collapses the bounded queues' full-ring grace
  /// spins: the peer only progresses while this task yields, so every extra
  /// pause on the only thread delays it.
  #[inline]
  fn record_wake_locality(&self, local: bool) {
    if self.end_cnt.same_core.load(Ordering::Relaxed) != local {
      self.end_cnt.same_core.store(local, Ordering::Relaxed);
      self.inner.queue().set_same_core(local);
    }
  }

  /// `true` when this channel carries no data items (`NullQueue`).
  #[inline]
  pub(crate) fn is_zero_data(&self) -> bool {
    self.end_cnt.zero_data
  }

  /// Spin ladder depth for an async waiter before registering (`0` when `Null` or same-core).
  #[inline]
  pub(crate) fn async_spin_step(&self) -> u32 {
    if self.end_cnt.zero_data || self.peer_on_this_thread() {
      0
    } else if self.cap() == Some(1) {
      ASYNC_SPIN_STEP_ONE
    } else {
      ASYNC_SPIN_STEP
    }
  }

  /// Full-ring grace probes an async sender runs before registering (`0` when same-core).
  ///
  /// The receive side has always collapsed its ladder through
  /// [`Self::async_spin_step`]; a sender on the same thread was still paying
  /// [`SEND_FULL_SPIN_CNT`] unconditional pauses per full ring, which on a core
  /// where one `pause` costs tens of cycles is the single most expensive step
  /// of the park-dense handoff. The consumer cannot publish the head advance
  /// while this task keeps the thread, so the pauses only delay it.
  #[inline]
  pub(crate) fn send_full_spin_step(&self) -> u32 {
    if self.peer_on_this_thread() {
      0
    } else {
      SEND_FULL_SPIN_CNT
    }
  }

  /// Signals any blocked, async, or selected receiver after an enqueue.
  ///
  /// Signals any blocked, async, or selected receiver after an enqueue, then
  /// drains the queue if the last receiver closed concurrently.
  ///
  /// The queue publishes the payload (and its cursor) with a `Release` store or
  /// RMW; the wait registry then probes with an `Acquire` load. Under the
  /// asymmetric protocol the probe runs `light_barrier` (free with membarrier
  /// registered) and the parked waiter closes the Dekker edge with a
  /// `heavy_barrier`. On SC-mode channels the producer instead runs the
  /// `sc_fence` here and the waiter pairs with the same fence, avoiding the
  /// waiter-side process-wide flush on every park.
  #[inline]
  pub(crate) fn on_send_published(&self) {
    if F::RxReg::TRACK_WAITER {
      let (local, rx_closed) = if F::Queue::PUSH_CLOSES_SC {
        self.rx_wait.try_wake_one_after_rmw_pub()
      } else {
        self.rx_wait.try_wake_one_pub()
      };
      if let Some(local) = local {
        self.record_wake_locality(local);
      }
      if rx_closed {
        self.drain_after_close();
      }
      return;
    }
    if !self.is_local() {
      barrier::light_barrier();
    }
    if self.is_tx_closed_post_publish() {
      self.drain_after_close();
    }
  }

  /// Signals up to `cnt` receivers after a batch enqueue, then drains if the
  /// last receiver closed concurrently.
  #[inline]
  pub(crate) fn on_send_n_published(&self, cnt: usize) {
    if cnt == 0 {
      return;
    }
    if F::RxReg::TRACK_WAITER {
      let rx_closed = if F::Queue::PUSH_CLOSES_SC {
        self.rx_wait.try_wake_many_after_rmw_pub(cnt)
      } else {
        self.rx_wait.try_wake_many_pub(cnt)
      };
      if rx_closed {
        self.drain_after_close();
      }
      return;
    }
    if !self.is_local() {
      barrier::light_barrier();
    }
    if self.is_tx_closed_post_publish() {
      self.drain_after_close();
    }
  }

  /// Forwards an unconsumed send wake baton to the next parked producer.
  #[inline]
  pub(crate) fn relay_send_baton(&self, was_woken: bool) {
    if was_woken && F::TxReg::HAS_MULTI_WAITER && !self.is_full() {
      self.tx_wait.wake_one();
    }
  }

  /// Forwards an unconsumed receive wake baton to the next parked consumer.
  #[inline]
  pub(crate) fn relay_recv_baton(&self, was_woken: bool) {
    if was_woken && F::RxReg::HAS_MULTI_WAITER && !self.is_empty() {
      self.rx_wait.wake_one();
    }
  }

  /// Signals any blocked or async sender after a dequeue publishes free space.
  ///
  /// Same publish/probe pairing as [`Self::on_send_published`], asymmetric or SC by mode.
  #[inline]
  pub(crate) fn on_recv(&self) {
    if F::TxReg::TRACK_WAITER
      && let Some(local) = self.tx_wait.try_wake_one()
    {
      self.record_wake_locality(local);
    }
  }

  /// Signals up to `cnt` senders after a batch dequeue frees that many slots.
  #[inline]
  pub(crate) fn on_recv_n(&self, cnt: usize) {
    if cnt > 0 && F::TxReg::TRACK_WAITER {
      self.tx_wait.try_wake_many(cnt);
    }
  }

  /// True once every receiver handle is gone, read from the hot `rx_wait`
  /// state byte when tracked so successful sends never bounce the cold `end_cnt` line.
  #[inline]
  pub(crate) fn is_tx_closed(&self) -> bool {
    if F::RxReg::TRACK_WAITER {
      self.rx_wait.is_rx_closed()
    } else {
      self.end_cnt.rx.load(Ordering::Acquire) == 0
    }
  }

  /// True once every sender handle is gone, read from the cold sender count.
  #[inline]
  pub(crate) fn is_rx_closed(&self) -> bool {
    self.end_cnt.tx.load(Ordering::Acquire) == 0
  }

  #[inline]
  pub(crate) fn tx_cnt(&self) -> usize {
    self.end_cnt.tx.load(Ordering::Acquire)
  }

  #[inline]
  pub(crate) fn rx_cnt(&self) -> usize {
    self.end_cnt.rx.load(Ordering::Acquire)
  }

  #[inline]
  pub(crate) fn len(&self) -> usize {
    self.inner.queue().len()
  }

  #[inline]
  pub(crate) fn cap(&self) -> Option<usize> {
    self.inner.queue().cap()
  }

  /// Initial backoff step for bounded SPSC slow paths so the peer drains or
  /// fills a batch in L1 before this side re-probes the shared cursor.
  #[inline]
  pub(crate) fn spsc_start_step(&self, cfg: BackoffCfg) -> u32 {
    /// Minimum bounded SPSC ring capacity enabling mid-ramp boundary batching.
    const SPSC_BATCH_MIN_CAP: usize = 16;
    /// Initial backoff step (`1 << 5 = 32` pauses) for bounded SPSC boundary batching.
    const SPSC_BATCH_START_STEP: u32 = 5;

    if F::Queue::IS_BOUNDED
      && !F::TxReg::HAS_MULTI_WAITER
      && !F::RxReg::HAS_MULTI_WAITER
      && cfg.spin_limit() > 0
      && self.cap().is_some_and(|c| c >= SPSC_BATCH_MIN_CAP)
    {
      SPSC_BATCH_START_STEP
        .min(cfg.spin_limit().saturating_sub(1))
        .min(cfg.yield_limit())
    } else {
      0
    }
  }

  #[inline]
  pub(crate) fn is_empty(&self) -> bool {
    self.inner.queue().is_empty()
  }

  /// Delegates to the queue's own cold fullness probe instead of a `cap`/`len`
  /// pair that could observe the two cursors at different times.
  #[inline]
  pub(crate) fn is_full(&self) -> bool {
    self.inner.queue().is_full()
  }
}

const _: () = assert!(size_of::<ChanShared<mpmc::Null>>() <= 512);
const _: () = assert!(size_of::<ChanShared<spsc::Ring<u8>>>() <= 1024);
