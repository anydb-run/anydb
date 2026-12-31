//! Behavior of the hybrid ready queue, the cooperative budget and task handles.
//!
//! Every test runs on its own libtest thread, so the thread-local core context
//! starts empty and the assertions about "outside a context" are exact.

#![expect(
  clippy::disallowed_methods,
  reason = "the test crosses a real thread boundary to exercise cross-core wake paths"
)]
use std::{
  cell::{Cell, RefCell},
  future::{Future, pending},
  io, mem,
  panic::{AssertUnwindSafe, catch_unwind},
  pin::Pin,
  rc::Rc,
  sync::mpsc,
  task::{Context, Poll, Waker},
  thread,
};

use hio_exec::{
  COOP_BUDGET, CoreContext, DriveStat, ExecError, JoinResultExt, WakeDrainQueue, spawn_local,
  try_spawn_local, yield_now,
};
use hio_trait::{LocalSpawn, WakeSink};

// ---------------------------------------------------------------------------
// Test futures
// ---------------------------------------------------------------------------

/// Future that re-queues itself on every poll until `stop` is set.
struct SelfWakeFut {
  /// Number of polls that actually requested a wake.
  cnt: Rc<Cell<usize>>,
  /// Set by a sibling task to let this future finish.
  stop: Rc<Cell<bool>>,
}

impl Future for SelfWakeFut {
  type Output = ();

  fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<()> {
    if self.stop.get() {
      return Poll::Ready(());
    }
    self.cnt.set(self.cnt.get() + 1);
    cx.waker().wake_by_ref();
    Poll::Pending
  }
}

/// Future that stores the polling waker and then stays pending.
struct StoreWakerFut {
  /// Slot receiving the cloned waker.
  slot: Rc<RefCell<Option<Waker>>>,
  /// Drop probe of this future.
  probe: Rc<Cell<usize>>,
}

impl Future for StoreWakerFut {
  type Output = ();

  fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<()> {
    *self.slot.borrow_mut() = Some(cx.waker().clone());
    Poll::Pending
  }
}

impl Drop for StoreWakerFut {
  fn drop(&mut self) {
    self.probe.set(self.probe.get() + 1);
  }
}

/// Future that never completes and counts its own drop.
struct ProbeFut {
  /// Number of times this future was dropped.
  probe: Rc<Cell<usize>>,
}

impl Future for ProbeFut {
  type Output = ();

  fn poll(self: Pin<&mut Self>, _cx: &mut Context<'_>) -> Poll<()> {
    Poll::Pending
  }
}

impl Drop for ProbeFut {
  fn drop(&mut self) {
    self.probe.set(self.probe.get() + 1);
  }
}

/// Round log shared by the interleaving tasks.
type RoundLog = Rc<RefCell<Vec<(u8, u8)>>>;

/// Logs one round and then yields, so two tasks interleave.
async fn log_round(id: u8, log: RoundLog, round_max: u8) {
  for round in 0..round_max {
    log.borrow_mut().push((id, round));
    yield_now().await;
  }
}

/// Polls a ready future once and fails when it is still pending.
fn poll_ready<T>(fut: &mut (impl Future<Output = T> + Unpin)) -> T {
  let mut cx = Context::from_waker(Waker::noop());
  match Pin::new(fut).poll(&mut cx) {
    Poll::Ready(val) => val,
    Poll::Pending => panic!("future is still pending after a full drive"),
  }
}

/// Future that logs its identifier and finishes on the first poll.
struct LogFut {
  /// Identifier written to the shared log.
  id: u8,
  /// Ordering log shared by every task of one test.
  log: Rc<RefCell<Vec<u8>>>,
}

impl Future for LogFut {
  type Output = ();

  fn poll(self: Pin<&mut Self>, _cx: &mut Context<'_>) -> Poll<()> {
    self.log.borrow_mut().push(self.id);
    Poll::Ready(())
  }
}

/// Future that spawns a sibling and yields in the same poll.
struct SpawnThenYieldFut {
  /// Ordering log shared by every task of one test.
  log: Rc<RefCell<Vec<u8>>>,
  /// Poll stage of this future.
  stage: u8,
}

impl Future for SpawnThenYieldFut {
  type Output = ();

  fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<()> {
    let this = self.get_mut();
    if this.stage != 0 {
      this.log.borrow_mut().push(4);
      return Poll::Ready(());
    }
    this.stage = 1;
    this.log.borrow_mut().push(1);
    let log = Rc::clone(&this.log);
    spawn_local(LogFut { id: 2, log }).detach();
    let mut yield_fut = yield_now();
    assert!(Pin::new(&mut yield_fut).poll(cx).is_pending());
    this.log.borrow_mut().push(3);
    Poll::Pending
  }
}

/// Future that polls [`yield_now`] once and then resolves in the same poll.
struct SelectYieldFut;

impl Future for SelectYieldFut {
  type Output = ();

  fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<()> {
    let mut yield_fut = yield_now();
    assert!(Pin::new(&mut yield_fut).poll(cx).is_pending());
    Poll::Ready(())
  }
}

/// Future that counts its polls and refreshes the stored waker.
struct CountStoreWakerFut {
  /// Number of polls seen so far.
  cnt: Rc<Cell<usize>>,
  /// Slot receiving the cloned waker.
  slot: Rc<RefCell<Option<Waker>>>,
}

impl Future for CountStoreWakerFut {
  type Output = ();

  fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<()> {
    self.cnt.set(self.cnt.get() + 1);
    *self.slot.borrow_mut() = Some(cx.waker().clone());
    Poll::Pending
  }
}

/// Future whose drop hands a waker to another thread and waits for its wake.
struct HandOffOnDropFut {
  /// Waker of the sibling task the other thread wakes.
  waker: Option<Waker>,
  /// Channel carrying that waker to the other thread.
  waker_tx: Option<mpsc::Sender<Waker>>,
  /// Signals that the wake on the other thread returned.
  done_rx: Option<mpsc::Receiver<()>>,
  /// Inbox of the owning context, read once the wake returned.
  sink: *const WakeDrainQueue,
  /// Whether the ticket of that wake reached the inbox.
  delivered: Rc<Cell<bool>>,
}

impl Future for HandOffOnDropFut {
  type Output = ();

  fn poll(self: Pin<&mut Self>, _cx: &mut Context<'_>) -> Poll<()> {
    Poll::Pending
  }
}

impl Drop for HandOffOnDropFut {
  fn drop(&mut self) {
    let Some(waker_tx) = self.waker_tx.take() else {
      return;
    };
    let waker = self.waker.take().expect("the waker is handed off once");
    let _ = waker_tx.send(waker);
    let done_rx = self.done_rx.take().expect("the done channel is read once");
    let _ = done_rx.recv();
    // SAFETY: the context drops this future before it drops the inbox, and the
    // flag read is one atomic load.
    self.delivered.set(unsafe { (*self.sink).has_pending() });
  }
}

/// Output value that reports when it is dropped.
struct OutProbe(Rc<Cell<usize>>);

impl Drop for OutProbe {
  fn drop(&mut self) {
    self.0.set(self.0.get() + 1);
  }
}

// ---------------------------------------------------------------------------
// Fairness and budget
// ---------------------------------------------------------------------------

#[test]
fn coop_budget_yields_at_budget() {
  const {
    assert!(COOP_BUDGET > 0);
  }

  let ctx = CoreContext::new();
  let poll_cnt = Rc::new(Cell::new(0));
  let stop = Rc::new(Cell::new(false));
  let stat: DriveStat = {
    let _guard = ctx.enter();
    spawn_local(SelfWakeFut {
      cnt: Rc::clone(&poll_cnt),
      stop: Rc::clone(&stop),
    })
    .detach();
    ctx.drive_budget(usize::from(COOP_BUDGET))
  };

  assert_eq!(stat.polled, usize::from(COOP_BUDGET));
  assert!(stat.has_more);
  assert_eq!(poll_cnt.get(), usize::from(COOP_BUDGET));

  // A tick of external work can run before the queue continues.
  stop.set(true);
  let _guard = ctx.enter();
  let rest = ctx.drive_until_idle();
  assert_eq!(rest, 1);
  assert!(!ctx.has_active());
}

#[test]
fn yield_now_rotates_fifo() {
  let ctx = CoreContext::new();
  let log = Rc::new(RefCell::new(Vec::new()));

  {
    let _guard = ctx.enter();
    // Spawned in reverse: the last spawned task sits in the LIFO slot.
    spawn_local(log_round(1, Rc::clone(&log), 2)).detach();
    spawn_local(log_round(0, Rc::clone(&log), 2)).detach();
    ctx.drive_until_idle();
  }

  let got = log.borrow().clone();
  assert_eq!(got, vec![(0, 0), (1, 0), (0, 1), (1, 1)]);
}

// ---------------------------------------------------------------------------
// Handles and shutdown
// ---------------------------------------------------------------------------

#[test]
fn spawn_local_join_detach_cancel_abort() {
  assert_eq!(
    try_spawn_local(async {}).err(),
    Some(ExecError::NoExecutor),
    "spawning outside a context must fail instead of panicking"
  );

  let ctx = CoreContext::new();

  // Join one completed task and release the reference with the output.
  let mut join = {
    let _guard = ctx.enter();
    let join = spawn_local(async { 7u32 });
    ctx.drive_until_idle();
    join
  };
  assert!(join.is_finished());
  assert_eq!(poll_ready(&mut join).unwrap(), 7);
  assert_eq!(
    poll_ready(&mut join).unwrap_err().kind(),
    io::ErrorKind::Other
  );

  // Detach a task that still runs.
  let hit = Rc::new(Cell::new(false));
  {
    let _guard = ctx.enter();
    let hit_task = Rc::clone(&hit);
    spawn_local(async move { hit_task.set(true) }).detach();
    ctx.drive_until_idle();
  }
  assert!(hit.get());

  // Cancel a pending task and read the cancellation through the result trait.
  let mut join = {
    let _guard = ctx.enter();
    let join = spawn_local(pending::<u32>());
    ctx.drive_until_idle();
    join.cancel();
    ctx.drive_until_idle();
    join
  };
  assert!(join.is_finished());
  let out = poll_ready(&mut join);
  assert!(out.is_cancelled());
  assert!(!out.is_panicked());
  assert_eq!(out.exec_error(), Some(ExecError::Cancelled));
  assert_eq!(out.unwrap_or_cancel(), None);

  // Abort drops the future without ever polling it.
  let probe = Rc::new(Cell::new(0));
  {
    let _guard = ctx.enter();
    spawn_local(ProbeFut {
      probe: Rc::clone(&probe),
    })
    .abort();
    ctx.drive_until_idle();
  }
  assert_eq!(probe.get(), 1);

  // The boxed local spawn path shares the same queue.
  let boxed_hit = Rc::new(Cell::new(false));
  {
    let _guard = ctx.enter();
    let boxed_task = Rc::clone(&boxed_hit);
    LocalSpawn::spawn_boxed(&ctx, Box::pin(async move { boxed_task.set(true) }));
    ctx.drive_until_idle();
  }
  assert!(boxed_hit.get());

  // A panicking future becomes a typed panic error.
  #[cfg(panic = "unwind")]
  {
    let mut join = {
      let _guard = ctx.enter();
      let join = spawn_local(async { panic!("boom") });
      ctx.drive_until_idle();
      join
    };
    let out = poll_ready(&mut join);
    assert!(out.is_panicked());
    assert!(!out.is_cancelled());
    assert_eq!(out.exec_error(), Some(ExecError::Panicked));
  }

  // Shutdown cancels a task that a join handle still keeps alive.
  let shutdown_probe = Rc::new(Cell::new(0));
  let mut join = {
    let ctx = CoreContext::new();
    let join = {
      let _guard = ctx.enter();
      let join = spawn_local(ProbeFut {
        probe: Rc::clone(&shutdown_probe),
      });
      ctx.drive_until_idle();
      join
    };
    assert!(ctx.has_active());
    drop(ctx);
    join
  };
  assert_eq!(
    shutdown_probe.get(),
    1,
    "shutdown must drop the live future"
  );
  assert!(join.is_finished());
  assert!(poll_ready(&mut join).is_cancelled());

  // A waker dropped after the guard exited but before the context drops must
  // unlink its task through the thread-local registration, not the guard.
  let waker_slot: Rc<RefCell<Option<Waker>>> = Rc::new(RefCell::new(None));
  let waker_probe = Rc::new(Cell::new(0));
  let ctx = {
    let ctx = CoreContext::new();
    {
      let _guard = ctx.enter();
      spawn_local(StoreWakerFut {
        slot: Rc::clone(&waker_slot),
        probe: Rc::clone(&waker_probe),
      })
      .detach();
      ctx.drive_until_idle();
    }
    move_ctx(ctx)
  };
  assert!(ctx.has_active());
  drop(waker_slot.borrow_mut().take());
  assert!(
    !ctx.has_active(),
    "the surviving waker must unlink its task"
  );
  assert_eq!(
    waker_probe.get(),
    1,
    "the waker drop freed the pending task"
  );
  drop(ctx);
}

/// Moves a context between stack slots without changing its boxed state.
#[inline(never)]
fn move_ctx(ctx: CoreContext) -> CoreContext {
  ctx
}

// ---------------------------------------------------------------------------
// Yield routing and guard lifetime
// ---------------------------------------------------------------------------

#[test]
fn yield_now_with_sibling_spawn_and_select() {
  // A sibling spawned in the same poll must not steal the FIFO route of the
  // task that is yielding.
  let ctx = CoreContext::new();
  let log = Rc::new(RefCell::new(Vec::new()));
  {
    let _guard = ctx.enter();
    spawn_local(SpawnThenYieldFut {
      log: Rc::clone(&log),
      stage: 0,
    })
    .detach();
    ctx.drive_until_idle();
  }
  assert_eq!(*log.borrow(), vec![1, 3, 2, 4]);

  // A combinator that polls `yield_now` and then resolves in the same poll must
  // not leak the FIFO hint to a later spawned task.
  let ctx = CoreContext::new();
  let log = Rc::new(RefCell::new(Vec::new()));
  {
    let _guard = ctx.enter();
    spawn_local(LogFut {
      id: 3,
      log: Rc::clone(&log),
    })
    .detach();
    spawn_local(LogFut {
      id: 4,
      log: Rc::clone(&log),
    })
    .detach();
    spawn_local(SelectYieldFut).detach();
    assert_eq!(ctx.drive_budget(1).polled, 1);
    spawn_local(LogFut {
      id: 2,
      log: Rc::clone(&log),
    })
    .detach();
    assert_eq!(ctx.drive_budget(1).polled, 1);
    ctx.drive_until_idle();
  }
  assert_eq!(*log.borrow(), vec![2, 3, 4]);
}

#[test]
fn guard_order_forget_cross_ctx_and_no_outer_enter() {
  // An inner context dropped before an outer guard of another context.
  let ctx1 = CoreContext::new();
  let ctx2 = CoreContext::new();
  let g1 = ctx1.enter();
  let g2 = ctx2.enter();
  drop(g1);
  drop(ctx1);
  drop(g2);
  assert_eq!(
    try_spawn_local(async {}).err(),
    Some(ExecError::NoExecutor),
    "a dropped context must not stay reachable"
  );

  // A forgotten guard must not keep the freed context reachable.
  let ctx = CoreContext::new();
  let guard = ctx.enter();
  mem::forget(guard);
  drop(ctx);
  assert_eq!(try_spawn_local(async {}).err(), Some(ExecError::NoExecutor));

  // Waking outside `enter` and driving without an outer guard must still work,
  // and must not leave the task marked as scheduled.
  let ctx = CoreContext::new();
  let cnt = Rc::new(Cell::new(0));
  let slot: Rc<RefCell<Option<Waker>>> = Rc::new(RefCell::new(None));
  {
    let _guard = ctx.enter();
    spawn_local(CountStoreWakerFut {
      cnt: Rc::clone(&cnt),
      slot: Rc::clone(&slot),
    })
    .detach();
    ctx.drive_until_idle();
  }
  assert_eq!(cnt.get(), 1);

  for expected in [2, 3] {
    let waker = slot
      .borrow_mut()
      .take()
      .expect("the task must store its waker");
    waker.wake();
    assert_eq!(ctx.drive_until_idle(), 1);
    assert_eq!(cnt.get(), expected);
  }
  drop(ctx);

  // A wake raised while a different context is entered routes to its owner.
  let ctx1 = CoreContext::new();
  let ctx2 = CoreContext::new();
  let cnt = Rc::new(Cell::new(0));
  let slot: Rc<RefCell<Option<Waker>>> = Rc::new(RefCell::new(None));
  {
    let _guard = ctx1.enter();
    spawn_local(CountStoreWakerFut {
      cnt: Rc::clone(&cnt),
      slot: Rc::clone(&slot),
    })
    .detach();
    ctx1.drive_until_idle();
  }
  let waker = slot
    .borrow_mut()
    .take()
    .expect("the task must store its waker");
  {
    let _guard = ctx2.enter();
    waker.wake();
  }
  assert_eq!(ctx1.drive_until_idle(), 1);
  assert_eq!(cnt.get(), 2);
  drop(ctx1);
  drop(ctx2);
}

#[test]
fn remote_wake_resolves_inbox_by_key() {
  let ctx1 = CoreContext::new();
  let ctx2 = CoreContext::new();
  let cnt = Rc::new(Cell::new(0));
  let slot: Rc<RefCell<Option<Waker>>> = Rc::new(RefCell::new(None));
  {
    let _guard = ctx2.enter();
    spawn_local(CountStoreWakerFut {
      cnt: Rc::clone(&cnt),
      slot: Rc::clone(&slot),
    })
    .detach();
    ctx2.drive_until_idle();
  }
  assert_eq!(cnt.get(), 1);
  let waker = slot
    .borrow_mut()
    .take()
    .expect("the task must store its waker");

  // The other thread reaches the inbox of `ctx2` by key alone: the by-ref wake
  // and the drop of the original both travel back as tickets, while the clone
  // and drop of a remote waker cancel each other out.
  thread::scope(|scope| {
    scope.spawn(move || {
      waker.wake_by_ref();
      drop(waker.clone());
      drop(waker);
    });
  });
  assert!(ctx2.wake_sink().has_pending());

  // The other context sees nothing of those tickets.
  {
    let _guard = ctx1.enter();
    assert_eq!(ctx1.drive_until_idle(), 0);
  }
  assert_eq!(ctx2.drive_until_idle(), 1);
  assert_eq!(cnt.get(), 2);
  assert!(!ctx2.wake_sink().has_pending());
  drop(ctx1);
  drop(ctx2);
}

#[test]
fn remote_waker_outlives_context() {
  let cnt = Rc::new(Cell::new(0));
  let slot: Rc<RefCell<Option<Waker>>> = Rc::new(RefCell::new(None));
  let ctx = CoreContext::new();
  {
    let _guard = ctx.enter();
    spawn_local(CountStoreWakerFut {
      cnt: Rc::clone(&cnt),
      slot: Rc::clone(&slot),
    })
    .detach();
    ctx.drive_until_idle();
  }
  let waker = slot
    .borrow_mut()
    .take()
    .expect("the task must store its waker");
  let (ready_tx, ready_rx) = mpsc::channel::<()>();
  let (go_tx, go_rx) = mpsc::channel::<()>();
  thread::scope(|scope| {
    scope.spawn(move || {
      // The clone made here is a remote waker; the original returns as a
      // ticket.
      let remote = waker.clone();
      waker.wake();
      let _ = ready_tx.send(());
      let _ = go_rx.recv();
      drop(remote);
    });
    let _ = ready_rx.recv();
    assert_eq!(ctx.drive_until_idle(), 1);
    assert_eq!(cnt.get(), 2);
    drop(slot.borrow_mut().take());
    // The context shuts down while the remote waker still owns the cell, so
    // the inbox is closed when the last reference returns.
    drop(ctx);
    let _ = go_tx.send(());
  });
  // The remote thread released the cell itself: a closed inbox hands the
  // ticket back, and the sender frees what it owns. Nothing is left to release
  // here, and a model checker reports a leak if that last reference were lost.
}

#[test]
fn remote_wake_during_context_drop_is_delivered() {
  let cnt = Rc::new(Cell::new(0));
  let slot: Rc<RefCell<Option<Waker>>> = Rc::new(RefCell::new(None));
  let delivered = Rc::new(Cell::new(false));
  let (waker_tx, waker_rx) = mpsc::channel::<Waker>();
  let (done_tx, done_rx) = mpsc::channel::<()>();
  let ctx = CoreContext::new();
  {
    let _guard = ctx.enter();
    spawn_local(CountStoreWakerFut {
      cnt: Rc::clone(&cnt),
      slot: Rc::clone(&slot),
    })
    .detach();
    ctx.drive_until_idle();
    let target = slot
      .borrow_mut()
      .take()
      .expect("the task must store its waker");
    // The blocker is linked after the target, so its drop runs while the
    // context is already shutting the target down.
    spawn_local(HandOffOnDropFut {
      waker: Some(target),
      waker_tx: Some(waker_tx),
      done_rx: Some(done_rx),
      sink: ctx.wake_sink(),
      delivered: Rc::clone(&delivered),
    })
    .detach();
  }
  thread::scope(|scope| {
    scope.spawn(move || {
      let waker = waker_rx.recv().expect("the blocker hands off the waker");
      waker.wake();
      let _ = done_tx.send(());
    });
    drop(ctx);
  });
  assert_eq!(cnt.get(), 1);
  assert!(
    delivered.get(),
    "a wake raised during the shutdown still reaches the open inbox"
  );
}

#[test]
fn context_in_tls_drops_cleanly() {
  // The thread-local is initialized before the context, so a reverse-order TLS
  // destructor run frees the context registry first. Shutdown must still unlink
  // every active node without reaching that registry.
  thread_local! {
    static CTX: RefCell<Option<CoreContext>> = const { RefCell::new(None) };
  }

  CTX.with(|slot| {
    let ctx = CoreContext::new();
    {
      let _guard = ctx.enter();
      // The task is queued and linked at the same time, with no driver run.
      spawn_local(pending::<()>()).detach();
    }
    assert!(ctx.has_active());
    *slot.borrow_mut() = Some(ctx);
  });
}

#[test]
fn join_drop_edge_case() {
  let ctx = CoreContext::new();

  // Dropping an unfinished handle still runs the task and releases its output.
  let probe = Rc::new(Cell::new(0));
  {
    let _guard = ctx.enter();
    let out = Rc::clone(&probe);
    let join = spawn_local(async move { OutProbe(out) });
    drop(join);
    ctx.drive_until_idle();
  }
  assert_eq!(probe.get(), 1, "the task must still run to completion");

  // A completed output is retained only while the join handle exists.
  let probe = Rc::new(Cell::new(0));
  {
    let _guard = ctx.enter();
    let out = Rc::clone(&probe);
    let join = spawn_local(async move { OutProbe(out) });
    ctx.drive_until_idle();
    assert_eq!(probe.get(), 0, "an unclaimed output must be retained");
    drop(join);
  }
  assert_eq!(
    probe.get(),
    1,
    "dropping the handle must release the output"
  );

  assert_eq!(Ok::<u32, io::Error>(9).unwrap_or_cancel(), Some(9));

  #[cfg(panic = "unwind")]
  {
    let mut join = {
      let _guard = ctx.enter();
      let join = spawn_local(async { panic!("boom") });
      ctx.drive_until_idle();
      join
    };
    let out = poll_ready(&mut join);
    assert!(out.is_panicked());
    let caught = catch_unwind(AssertUnwindSafe(|| out.unwrap_or_cancel()));
    assert!(
      caught.is_err(),
      "unwrap_or_cancel must panic on a panicked task"
    );
  }
}
