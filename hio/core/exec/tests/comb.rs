//! Black-box tests of the zero-allocation future combinators.

use core::{
  future::Future,
  mem, pin as core_pin,
  pin::Pin,
  task::{Context, Poll, Waker},
};
use std::{
  cell::{Cell, RefCell},
  rc::Rc,
};

use hio_exec::{Either, join, join_all, join_wave, select, try_join, try_join_all};
use hio_test_support::block_on;

/// Future that reports `Pending` a fixed number of times before yielding
/// `value`, counting polls and recording when it drops.
struct Probe<T> {
  value: Option<T>,
  pending_left: usize,
  poll_cnt: Rc<Cell<usize>>,
  drop_cnt: Rc<Cell<usize>>,
}

impl<T> Probe<T> {
  fn new(value: T, pending_left: usize) -> Self {
    Self {
      value: Some(value),
      pending_left,
      poll_cnt: Rc::new(Cell::new(0)),
      drop_cnt: Rc::new(Cell::new(0)),
    }
  }

  fn poll_cnt(&self) -> Rc<Cell<usize>> {
    Rc::clone(&self.poll_cnt)
  }

  fn drop_cnt(&self) -> Rc<Cell<usize>> {
    Rc::clone(&self.drop_cnt)
  }
}

impl<T: Unpin> Future for Probe<T> {
  type Output = T;

  fn poll(self: Pin<&mut Self>, _cx: &mut Context<'_>) -> Poll<T> {
    let this = self.get_mut();
    this.poll_cnt.set(this.poll_cnt.get() + 1);
    if this.pending_left > 0 {
      this.pending_left -= 1;
      return Poll::Pending;
    }
    let Some(val) = this.value.take() else {
      return Poll::Pending;
    };
    Poll::Ready(val)
  }
}

impl<T> Drop for Probe<T> {
  fn drop(&mut self) {
    self.drop_cnt.set(self.drop_cnt.get() + 1);
  }
}

#[test]
fn join_never_repolls_a_ready_arm() {
  let (a, b) = (Probe::new(7u8, 0), Probe::new(9u16, 2));
  let (ap, bp) = (a.poll_cnt(), b.poll_cnt());
  assert_eq!(block_on(join(a, b)), (7, 9));
  assert_eq!((ap.get(), bp.get()), (1, 3));
}

#[test]
fn join_cancelled_drops_both() {
  let (a, b) = (Probe::new(1u8, 10), Probe::new(2u8, 10));
  let (ad, bd) = (a.drop_cnt(), b.drop_cnt());
  {
    let mut fut = core_pin::pin!(join(a, b));
    let mut cx = Context::from_waker(Waker::noop());
    assert!(fut.as_mut().poll(&mut cx).is_pending());
  }
  assert_eq!((ad.get(), bd.get()), (1, 1));
}

#[test]
fn try_join_returns_in_order_and_stops_polling_ready_arm() {
  let (a, b) = (
    Probe::new(Ok::<u8, &'static str>(3), 2),
    Probe::new(Ok::<u16, &'static str>(4), 0),
  );
  let (ap, bp) = (a.poll_cnt(), b.poll_cnt());
  assert_eq!(block_on(try_join(a, b)), Ok((3, 4)));
  assert_eq!((ap.get(), bp.get()), (3, 1));
}

#[test]
fn try_join_short_circuits_on_first_error_and_drops_sibling() {
  let (a, b) = (
    Probe::new(Err::<u8, &'static str>("left"), 0),
    Probe::new(Ok::<u16, &'static str>(9), 0),
  );
  let (bp, ad, bd) = (b.poll_cnt(), a.drop_cnt(), b.drop_cnt());
  assert_eq!(block_on(try_join(a, b)), Err("left"));
  assert_eq!((bp.get(), ad.get(), bd.get()), (0, 1, 1));
}

#[test]
fn select_left_wins_and_drops_right_without_polling_it() {
  let (a, b) = (Probe::new(11u8, 0), Probe::new(22u8, 0));
  let (bp, ad, bd) = (b.poll_cnt(), a.drop_cnt(), b.drop_cnt());
  assert_eq!(block_on(select(a, b)), Either::Left(11));
  assert_eq!((bp.get(), ad.get(), bd.get()), (0, 1, 1));
}

#[test]
fn select_right_wins_and_drops_pending_left() {
  let (a, b) = (Probe::new(11u8, 5), Probe::new(22u8, 0));
  let (ap, bp, ad) = (a.poll_cnt(), b.poll_cnt(), a.drop_cnt());
  assert_eq!(block_on(select(a, b)), Either::Right(22));
  assert_eq!((ap.get(), bp.get(), ad.get()), (1, 1, 1));
}

#[test]
fn select_returns_on_the_first_ready_poll() {
  let (a, b) = (Probe::new(1u8, 1), Probe::new(2u8, 3));
  let (ap, bp) = (a.poll_cnt(), b.poll_cnt());
  assert_eq!(block_on(select(a, b)), Either::Left(1));
  assert_eq!((ap.get(), bp.get()), (2, 1));
}

/// Future probe tracking peak concurrent in-flight polls alongside poll and drop counts.
struct WaveProbe<T> {
  value: Option<T>,
  pending_left: usize,
  active_now: Rc<Cell<usize>>,
  peak_active: Rc<Cell<usize>>,
  poll_cnt: Rc<Cell<usize>>,
  drop_cnt: Rc<Cell<usize>>,
  entered: bool,
}

impl<T> WaveProbe<T> {
  fn new(
    value: T,
    pending_left: usize,
    active_now: Rc<Cell<usize>>,
    peak_active: Rc<Cell<usize>>,
  ) -> Self {
    Self {
      value: Some(value),
      pending_left,
      active_now,
      peak_active,
      poll_cnt: Rc::new(Cell::new(0)),
      drop_cnt: Rc::new(Cell::new(0)),
      entered: false,
    }
  }

  fn poll_cnt(&self) -> Rc<Cell<usize>> {
    Rc::clone(&self.poll_cnt)
  }

  fn drop_cnt(&self) -> Rc<Cell<usize>> {
    Rc::clone(&self.drop_cnt)
  }
}

impl<T: Unpin> Future for WaveProbe<T> {
  type Output = T;

  fn poll(self: Pin<&mut Self>, _cx: &mut Context<'_>) -> Poll<T> {
    let this = self.get_mut();
    this.poll_cnt.set(this.poll_cnt.get() + 1);
    if !this.entered {
      this.entered = true;
      let next = this.active_now.get() + 1;
      this.active_now.set(next);
      if next > this.peak_active.get() {
        this.peak_active.set(next);
      }
    }
    if this.pending_left > 0 {
      this.pending_left -= 1;
      return Poll::Pending;
    }
    this.entered = false;
    this.active_now.set(this.active_now.get() - 1);
    let Some(val) = this.value.take() else {
      return Poll::Pending;
    };
    Poll::Ready(val)
  }
}

impl<T> Drop for WaveProbe<T> {
  fn drop(&mut self) {
    if self.entered {
      self.entered = false;
      self.active_now.set(self.active_now.get() - 1);
    }
    self.drop_cnt.set(self.drop_cnt.get() + 1);
  }
}

type CountVec = Vec<Rc<Cell<usize>>>;
type ProbeBatch<T> = (Vec<Probe<T>>, CountVec, CountVec);

fn make_probes<T>(n: usize, mk: impl Fn(usize) -> (T, usize)) -> ProbeBatch<T> {
  let (mut futs, mut polls, mut drops) = (
    Vec::with_capacity(n),
    Vec::with_capacity(n),
    Vec::with_capacity(n),
  );
  for idx in 0..n {
    let (val, pending) = mk(idx);
    let p = Probe::new(val, pending);
    polls.push(p.poll_cnt());
    drops.push(p.drop_cnt());
    futs.push(p);
  }
  (futs, polls, drops)
}

#[test]
fn join_all_empty_and_preserves_order_across_inline_and_overflow() {
  assert!(block_on(join_all(Vec::<Probe<u8>>::new())).is_empty());

  for n in [1_usize, 16, 17, 64] {
    let (futs, polls, drops) = make_probes(n, |idx| (idx, (n - 1 - idx) % 5));
    assert_eq!(block_on(join_all(futs)), (0..n).collect::<Vec<_>>());
    for idx in 0..n {
      assert_eq!(polls[idx].get(), (n - 1 - idx) % 5 + 1);
      assert_eq!(drops[idx].get(), 1);
    }
  }
}

#[test]
fn join_all_cancelled_drops_all_inline_and_overflow() {
  for n in [16_usize, 24] {
    let (futs, _, drops) = make_probes(n, |idx| (idx, 10));
    {
      let mut fut = core_pin::pin!(join_all(futs));
      let mut cx = Context::from_waker(Waker::noop());
      assert!(fut.as_mut().poll(&mut cx).is_pending());
    }
    for d in drops {
      assert_eq!(d.get(), 1);
    }
  }
}

#[test]
fn join_wave_bounds_concurrency_preserves_order_and_drops_on_cancel() {
  assert!(block_on(join_wave(Vec::<Probe<u8>>::new(), 4)).is_empty());
  assert!(block_on(join_wave(Vec::<Probe<u8>>::new(), 0)).is_empty());

  struct WaveBatch {
    futs: Vec<WaveProbe<usize>>,
    active: Rc<Cell<usize>>,
    peak: Rc<Cell<usize>>,
    polls: CountVec,
    drops: CountVec,
  }

  fn make_wave(n: usize, pending: impl Fn(usize) -> usize) -> WaveBatch {
    let (active, peak) = (Rc::new(Cell::new(0)), Rc::new(Cell::new(0)));
    let (mut futs, mut polls, mut drops) = (
      Vec::with_capacity(n),
      Vec::with_capacity(n),
      Vec::with_capacity(n),
    );
    for idx in 0..n {
      let p = WaveProbe::new(idx, pending(idx), Rc::clone(&active), Rc::clone(&peak));
      polls.push(p.poll_cnt());
      drops.push(p.drop_cnt());
      futs.push(p);
    }
    WaveBatch {
      futs,
      active,
      peak,
      polls,
      drops,
    }
  }

  let w0 = make_wave(10, |i| i % 3);
  assert_eq!(block_on(join_wave(w0.futs, 0)), (0..10).collect::<Vec<_>>());
  assert_eq!((w0.peak.get(), w0.active.get()), (1, 0));

  for (width, total) in [(4_usize, 25_usize), (20, 40)] {
    let w = make_wave(total, |i| (total - i) % 4);
    assert_eq!(
      block_on(join_wave(w.futs, width)),
      (0..total).collect::<Vec<_>>()
    );
    assert!(w.peak.get() >= 1 && w.peak.get() <= width && w.active.get() == 0);
    for idx in 0..total {
      assert_eq!(
        (w.polls[idx].get(), w.drops[idx].get()),
        ((total - idx) % 4 + 1, 1)
      );
    }
  }

  let wc = make_wave(8, |_| 5);
  {
    let mut fut = core_pin::pin!(join_wave(wc.futs, 3));
    let mut cx = Context::from_waker(Waker::noop());
    assert!(fut.as_mut().poll(&mut cx).is_pending());
    assert_eq!(wc.active.get(), 3);
  }
  assert_eq!(wc.active.get(), 0);
  for idx in 0..8 {
    assert_eq!(
      (wc.drops[idx].get(), wc.polls[idx].get()),
      (1, usize::from(idx < 3))
    );
  }
}

#[test]
fn try_join_all_ok_and_short_circuit_drops_remaining() {
  assert_eq!(
    block_on(try_join_all(Vec::<Probe<Result<u8, &'static str>>>::new())),
    Ok(Vec::new())
  );

  for n in [1_usize, 16, 17, 24] {
    let (futs, polls, drops) = make_probes(n, |idx| (Ok::<usize, usize>(idx * 10), idx % 4));
    let want: Vec<usize> = (0..n).map(|i| i * 10).collect();
    assert_eq!(block_on(try_join_all(futs)), Ok(want));
    for idx in 0..n {
      assert_eq!(polls[idx].get(), idx % 4 + 1);
      assert_eq!(drops[idx].get(), 1);
    }
  }

  for err_idx in [5_usize, 18] {
    let (futs, polls, drops) = make_probes(24, |idx| {
      if idx == err_idx {
        (Err(idx), 0)
      } else {
        (Ok(idx), 3)
      }
    });
    assert_eq!(block_on(try_join_all(futs)), Err(err_idx));
    for idx in 0..24 {
      assert_eq!(drops[idx].get(), 1);
      assert_eq!(polls[idx].get(), usize::from(idx <= err_idx));
    }
  }
}

mod cross_thread {
  #![expect(
    clippy::disallowed_types,
    reason = "cross-thread Waker test requires Arc, AtomicBool, and AtomicUsize"
  )]
  #![expect(
    clippy::disallowed_methods,
    reason = "cross-thread Waker test requires std::thread::spawn"
  )]

  use core::{
    future::Future,
    iter::once,
    pin::{Pin, pin},
    task::{Context, Poll, Waker},
  };
  use std::{
    cell::RefCell,
    rc::Rc,
    sync::{
      Arc,
      atomic::{AtomicBool, AtomicUsize, Ordering},
    },
    task::Wake,
    thread::{self, JoinHandle, Thread},
    time::Duration,
  };

  use super::{HugeHintIter, block_on, join_all, join_wave, try_join_all};

  pub(super) struct HitWake(AtomicUsize);
  impl HitWake {
    pub(super) fn hits(&self) -> usize {
      self.0.load(Ordering::Relaxed)
    }
  }
  impl Wake for HitWake {
    fn wake(self: Arc<Self>) {
      self.wake_by_ref();
    }
    fn wake_by_ref(self: &Arc<Self>) {
      self.0.fetch_add(1, Ordering::Relaxed);
    }
  }

  pub(super) fn hit_waker() -> (Waker, Arc<HitWake>) {
    let wake = Arc::new(HitWake(AtomicUsize::new(0)));
    (Waker::from(Arc::clone(&wake)), wake)
  }

  struct ThreadWake {
    thread: Thread,
    notified: AtomicBool,
  }
  impl Wake for ThreadWake {
    fn wake(self: Arc<Self>) {
      self.wake_by_ref();
    }
    fn wake_by_ref(self: &Arc<Self>) {
      self.notified.store(true, Ordering::Release);
      self.thread.unpark();
    }
  }

  fn block_sync<F: Future>(fut: F) -> F::Output {
    let mut fut = pin!(fut);
    let sig = Arc::new(ThreadWake {
      thread: thread::current(),
      notified: AtomicBool::new(false),
    });
    let waker = Waker::from(Arc::clone(&sig));
    let mut cx = Context::from_waker(&waker);
    loop {
      sig.notified.store(false, Ordering::Release);
      if let Poll::Ready(out) = fut.as_mut().poll(&mut cx) {
        return out;
      }
      while !sig.notified.load(Ordering::Acquire) {
        thread::park_timeout(Duration::from_millis(50));
      }
    }
  }

  struct RemoteCtx {
    threads: Rc<RefCell<Vec<JoinHandle<()>>>>,
    wake_ops: Arc<AtomicUsize>,
    gate: Option<Arc<AtomicBool>>,
  }

  struct RemoteFut<T> {
    val: Option<T>,
    ready: Arc<AtomicBool>,
    started: bool,
    gate: Option<Arc<AtomicBool>>,
    threads: Rc<RefCell<Vec<JoinHandle<()>>>>,
    wake_ops: Arc<AtomicUsize>,
  }

  impl<T> RemoteFut<T> {
    fn new(val: T, ctx: &RemoteCtx) -> Self {
      Self {
        val: Some(val),
        ready: Arc::new(AtomicBool::new(false)),
        started: false,
        gate: ctx.gate.clone(),
        threads: Rc::clone(&ctx.threads),
        wake_ops: Arc::clone(&ctx.wake_ops),
      }
    }
  }

  impl<T: Unpin> Future for RemoteFut<T> {
    type Output = T;
    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<T> {
      let this = self.get_mut();
      if this.ready.load(Ordering::Acquire)
        && let Some(val) = this.val.take()
      {
        return Poll::Ready(val);
      }
      if !this.started {
        this.started = true;
        let (w, ready, gate, ops) = (
          cx.waker().clone(),
          Arc::clone(&this.ready),
          this.gate.clone(),
          Arc::clone(&this.wake_ops),
        );
        this.threads.borrow_mut().push(thread::spawn(move || {
          if let Some(g) = gate {
            while !g.load(Ordering::Acquire) {
              thread::yield_now();
            }
          }
          let w2 = w.clone();
          w2.wake_by_ref();
          drop(w2);
          ready.store(true, Ordering::Release);
          ops.fetch_add(1, Ordering::Relaxed);
          w.wake();
        }));
      }
      Poll::Pending
    }
  }

  #[test]
  fn ur5_01_cross_thread_waker_clone_wake_drop_and_delayed_wake() {
    let mut ctx = RemoteCtx {
      threads: Rc::new(RefCell::new(Vec::new())),
      wake_ops: Arc::new(AtomicUsize::new(0)),
      gate: None,
    };
    for round in 0..6_usize {
      let n = 16_usize;
      let f_all = (0..n).map(|i| RemoteFut::new(i + round, &ctx));
      assert_eq!(
        block_sync(join_all(f_all)),
        (0..n).map(|i| i + round).collect::<Vec<_>>()
      );
      let f_wave = (0..n).map(|i| RemoteFut::new(i * 2, &ctx));
      assert_eq!(
        block_sync(join_wave(f_wave, 4)),
        (0..n).map(|i| i * 2).collect::<Vec<_>>()
      );
      let f_try = (0..n).map(|i| RemoteFut::new(Ok::<usize, usize>(i + 10), &ctx));
      assert_eq!(
        block_sync(try_join_all(f_try)),
        Ok((0..n).map(|i| i + 10).collect::<Vec<_>>())
      );
    }

    // Delayed cross-thread wakes after try_join_all short-circuit and cancelled drop.
    let err_ctx = RemoteCtx {
      threads: Rc::clone(&ctx.threads),
      wake_ops: Arc::clone(&ctx.wake_ops),
      gate: None,
    };
    let gate = Arc::new(AtomicBool::new(false));
    ctx.gate = Some(Arc::clone(&gate));
    let slow_li = (0..4).map(|_| RemoteFut::new(Ok::<usize, usize>(1), &ctx));
    let err_fut = RemoteFut::new(Err::<usize, usize>(99), &err_ctx);
    assert_eq!(
      block_sync(try_join_all(slow_li.chain(once(err_fut)))),
      Err(99)
    );
    {
      let cancelled: Vec<_> = (0..8).map(|_| RemoteFut::new(0_usize, &ctx)).collect();
      let mut fut = pin!(join_all(cancelled));
      let w = Waker::from(Arc::new(ThreadWake {
        thread: thread::current(),
        notified: AtomicBool::new(false),
      }));
      let mut poll_cx = Context::from_waker(&w);
      assert!(fut.as_mut().poll(&mut poll_cx).is_pending());
    }
    gate.store(true, Ordering::Release);
    for h in ctx.threads.borrow_mut().drain(..) {
      assert!(h.join().is_ok());
    }
    assert!(ctx.wake_ops.load(Ordering::Relaxed) >= 6 * 48 + 12);
  }

  #[test]
  fn ur5_02_combinators_cap_inflated_size_hint_without_oom() {
    let mk = || HugeHintIter {
      next_val: 0,
      limit: 5,
    };
    assert_eq!(block_on(join_wave(mk(), 2)), vec![0, 1, 2, 3, 4]);
    assert_eq!(block_on(join_all(mk())), vec![0, 1, 2, 3, 4]);
    let res = block_on(try_join_all(
      mk().map(|f| async move { Ok::<usize, ()>(f.await) }),
    ));
    assert_eq!(res, Ok(vec![0, 1, 2, 3, 4]));
  }
}

struct ManualSlotCtrl {
  ready: Rc<Cell<bool>>,
  waker: Rc<RefCell<Option<Waker>>>,
  poll_cnt: Rc<Cell<usize>>,
}

struct ManualSlotFut<T> {
  value: Option<T>,
  ctrl: Rc<ManualSlotCtrl>,
}

impl<T> ManualSlotFut<T> {
  fn new(value: T) -> (Self, Rc<ManualSlotCtrl>) {
    let ctrl = Rc::new(ManualSlotCtrl {
      ready: Rc::new(Cell::new(false)),
      waker: Rc::new(RefCell::new(None)),
      poll_cnt: Rc::new(Cell::new(0)),
    });
    (
      Self {
        value: Some(value),
        ctrl: Rc::clone(&ctrl),
      },
      ctrl,
    )
  }
}

impl<T: Unpin> Future for ManualSlotFut<T> {
  type Output = T;

  fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<T> {
    let this = self.get_mut();
    this.ctrl.poll_cnt.set(this.ctrl.poll_cnt.get() + 1);
    if this.ctrl.ready.get()
      && let Some(val) = this.value.take()
    {
      return Poll::Ready(val);
    }
    *this.ctrl.waker.borrow_mut() = Some(cx.waker().clone());
    Poll::Pending
  }
}

struct BigFut([u8; 4096]);

impl Future for BigFut {
  type Output = usize;

  fn poll(self: Pin<&mut Self>, _cx: &mut Context<'_>) -> Poll<Self::Output> {
    Poll::Ready(self.0.len())
  }
}

struct BigResultFut([u8; 4096]);

impl Future for BigResultFut {
  type Output = Result<usize, ()>;

  fn poll(self: Pin<&mut Self>, _cx: &mut Context<'_>) -> Poll<Self::Output> {
    Poll::Ready(Ok(self.0.len()))
  }
}

struct HugeHintIter {
  next_val: usize,
  limit: usize,
}

impl Iterator for HugeHintIter {
  type Item = Probe<usize>;

  fn next(&mut self) -> Option<Self::Item> {
    if self.next_val >= self.limit {
      return None;
    }
    let val = self.next_val;
    self.next_val += 1;
    Some(Probe::new(val, 0))
  }

  fn size_hint(&self) -> (usize, Option<usize>) {
    (usize::MAX, None)
  }
}

#[test]
fn ur4_01_join_wave_never_repolls_pending_slot_in_single_poll() {
  let p0 = Probe::new(10_usize, 5);
  let p1 = Probe::new(20_usize, 0);
  let p2 = Probe::new(30_usize, 0);
  let polls = [p0.poll_cnt(), p1.poll_cnt(), p2.poll_cnt()];
  let drops = [p0.drop_cnt(), p1.drop_cnt(), p2.drop_cnt()];

  let (waker, _) = cross_thread::hit_waker();
  let mut cx = Context::from_waker(&waker);
  {
    let mut fut = core_pin::pin!(join_wave([p0, p1, p2], 2));
    assert!(fut.as_mut().poll(&mut cx).is_pending());
    assert_eq!(polls[0].get(), 1, "pending slot 0 must only be polled once");
    assert_eq!(polls[1].get(), 1);
    assert_eq!(polls[2].get(), 1);
  }
  for d in drops {
    assert_eq!(d.get(), 1);
  }
}

type ManualSlots<T> = (Vec<ManualSlotFut<T>>, Vec<Rc<ManualSlotCtrl>>);

fn make_manual_slots<T>(n: usize, mk: impl Fn(usize) -> T) -> ManualSlots<T> {
  let (mut futs, mut ctrls) = (Vec::with_capacity(n), Vec::with_capacity(n));
  for idx in 0..n {
    let (f, ctrl) = ManualSlotFut::new(mk(idx));
    futs.push(f);
    ctrls.push(ctrl);
  }
  (futs, ctrls)
}

fn drive_manual_slots<F: Future>(
  mut fut: Pin<&mut F>,
  ctrls: &[Rc<ManualSlotCtrl>],
  cx: &mut Context<'_>,
  pick: impl Fn(usize) -> usize,
) -> Option<F::Output> {
  assert!(fut.as_mut().poll(cx).is_pending());
  for ctrl in ctrls {
    assert_eq!(ctrl.poll_cnt.get(), 1);
  }
  let mut out = None;
  for step in 0..ctrls.len() {
    let slot = pick(step);
    ctrls[slot].ready.set(true);
    if let Some(w) = ctrls[slot].waker.borrow_mut().take() {
      w.wake();
    }
    if let Poll::Ready(res) = fut.as_mut().poll(cx) {
      out = Some(res);
    }
  }
  assert_eq!(
    ctrls.iter().map(|c| c.poll_cnt.get()).sum::<usize>(),
    2 * ctrls.len()
  );
  out
}

#[test]
fn ur4_01_join_wave_yields_on_poll_budget_for_continuous_ready_stream() {
  let total = 200_usize;
  let (futs, polls, drops) = make_probes(total, |idx| (idx, 0));
  let (waker, wake_hits) = cross_thread::hit_waker();
  let mut cx = Context::from_waker(&waker);
  let mut fut = core_pin::pin!(join_wave(futs, 4));

  assert!(fut.as_mut().poll(&mut cx).is_pending());
  assert!(wake_hits.hits() >= 1);
  assert!(polls.iter().filter(|p| p.get() > 0).count() < total);

  let mut final_out = None;
  for _ in 0..16 {
    if let Poll::Ready(out) = fut.as_mut().poll(&mut cx) {
      final_out = Some(out);
      break;
    }
  }
  assert_eq!(final_out, Some((0..total).collect::<Vec<_>>()));
  for d in drops {
    assert_eq!(d.get(), 1);
  }
}

#[test]
fn ur4_01_join_all_and_try_join_all_dispatch_by_slot_waker_in_linear_polls() {
  let n = 64_usize;
  let (outer_waker, _) = cross_thread::hit_waker();
  let mut cx = Context::from_waker(&outer_waker);

  let (fut_li, ctrls) = make_manual_slots(n, |idx| idx * 3);
  let done = drive_manual_slots(core_pin::pin!(join_all(fut_li)), &ctrls, &mut cx, |s| {
    n - 1 - s
  });
  assert_eq!(done, Some((0..n).map(|i| i * 3).collect()));

  let (try_fut, try_ctrls) = make_manual_slots(n, |idx| Ok::<usize, ()>(idx * 5));
  let try_done = drive_manual_slots(
    core_pin::pin!(try_join_all(try_fut)),
    &try_ctrls,
    &mut cx,
    |s| (s * 17) % n,
  );
  assert_eq!(try_done, Some(Ok((0..n).map(|i| i * 5).collect())));
}

#[test]
fn ur4_01_small_concurrency_avoids_16_slot_inline_stack_bloat() {
  let inline_budget_16 = 16 * mem::size_of::<Option<BigFut>>();
  let f_all = join_all([BigFut([0; 4096])]);
  let f_wave = join_wave([BigFut([0; 4096])], 1);
  let f_try = try_join_all([BigResultFut([0; 4096])]);
  let f_vec = join_all(Vec::<BigFut>::new());

  for sz in [
    mem::size_of_val(&f_all),
    mem::size_of_val(&f_wave),
    mem::size_of_val(&f_try),
  ] {
    assert!(sz * 4 < inline_budget_16);
  }
  assert!(mem::size_of_val(&f_vec) < 1024);
  assert_eq!(block_on(f_all), vec![4096]);
  assert_eq!(block_on(f_wave), vec![4096]);
  assert_eq!(block_on(f_try), Ok(vec![4096]));
  assert!(block_on(f_vec).is_empty());
}

// Combined into ur5_02_combinators_cap_inflated_size_hint_without_oom above.
