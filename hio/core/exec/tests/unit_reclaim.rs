//! Reclaim hook registration, clearing and weak-owner behavior.

#![cfg(feature = "std")]

use core::{
  cell::{Cell, RefCell},
  future::poll_fn,
  task::{Poll, Waker},
  time::Duration,
};
use std::rc::Rc;

use hio_exec::{
  __test_reclaim::ReclaimHookList, CoreContext, Executor, RECLAIM_INTERVAL_NS, ReclaimSlot,
  WeakReclaim,
};
use hio_mock::{MockDriver, MockWake};
use hio_trait::{Cap, Clock, DriverCfg, IoDriver, IoResult, ReclaimHook};

struct RegisterOnDrop {
  list: *const ReclaimHookList,
  fired: Cell<bool>,
}

impl ReclaimHook for RegisterOnDrop {
  fn on_reclaim(&self, _now_ns: u64) {}
}

impl Drop for RegisterOnDrop {
  fn drop(&mut self) {
    if self.fired.replace(true) {
      return;
    }
    // SAFETY: `clear` owns the list for the whole call and drops this hook
    // synchronously inside it.
    let list = unsafe { &*self.list };
    list.register(Rc::new(NoopHook), 0);
  }
}

struct NoopHook;

impl ReclaimHook for NoopHook {
  fn on_reclaim(&self, _now_ns: u64) {}
}

struct TickHook {
  cnt: Rc<Cell<usize>>,
}

impl ReclaimHook for TickHook {
  fn on_reclaim(&self, _now_ns: u64) {
    self.cnt.set(self.cnt.get() + 1);
  }
}

#[test]
fn saturated_clock_has_no_reclaim_deadline() {
  let cnt = Rc::new(Cell::new(0));
  let origin = u64::MAX - RECLAIM_INTERVAL_NS / 2;
  let list = ReclaimHookList::new(origin, 0);
  list.register(
    Rc::new(TickHook {
      cnt: Rc::clone(&cnt),
    }),
    origin,
  );
  assert_eq!(list.next_reclaim_ns(), None);
  assert_eq!(list.run_due(u64::MAX), 0);
  assert_eq!(cnt.get(), 0, "a saturated deadline must not fire hooks");

  let ctx = CoreContext::with_now_ns(u64::MAX);
  let id = ctx.register_reclaim(Rc::new(TickHook {
    cnt: Rc::clone(&cnt),
  }));
  assert_eq!(ctx.next_reclaim_ns(), None);
  let stat = ctx.advance_time(u64::MAX);
  assert_eq!(stat.reclaimed, 0);
  assert_eq!(cnt.get(), 0);
  assert!(ctx.unregister_reclaim(id));
  let ctx = CoreContext::with_now_ns(u64::MAX - RECLAIM_INTERVAL_NS);
  ctx.register_reclaim(Rc::new(NoopHook));
  assert_eq!(ctx.next_reclaim_ns(), Some(u64::MAX));
}

#[test]
fn clear_drops_hooks_registered_during_drop() {
  let list = ReclaimHookList::new(0, 1);
  list.register(
    Rc::new(RegisterOnDrop {
      list: &raw const list,
      fired: Cell::new(false),
    }),
    0,
  );
  assert!(!list.is_empty());
  list.clear();
  assert!(
    list.is_empty(),
    "a hook registered during Drop is swept by the same clear"
  );
}

#[test]
fn dropping_a_reclaim_slot_outside_an_entered_context_unregisters_it() {
  let ctx = CoreContext::new();
  let slot = ReclaimSlot::new();
  let id = {
    let _guard = ctx.enter();
    slot
      .arm(Rc::new(NoopHook))
      .expect("register on the entered context")
  };
  drop(slot);
  let _guard = ctx.enter();
  assert!(
    !ctx.unregister_reclaim(id),
    "a dropped slot left its hook registered in the owning context"
  );
}

#[test]
fn dropping_a_slot_of_one_context_never_touches_another_context() {
  let a = CoreContext::new();
  let b = CoreContext::new();
  let slot = ReclaimSlot::new();
  let id_a = {
    let _guard = a.enter();
    slot.arm(Rc::new(NoopHook)).expect("arm on a")
  };
  let id_b = {
    let _guard = b.enter();
    b.register_reclaim(Rc::new(NoopHook))
  };
  {
    let _guard = b.enter();
    drop(slot);
  }
  let _guard = b.enter();
  assert!(
    b.unregister_reclaim(id_b),
    "dropping A's slot removed B's hook (id_a={id_a:?} id_b={id_b:?})"
  );
}

struct DirtyTrackedHook {
  dirty: Rc<Cell<bool>>,
  ticks: Rc<Cell<usize>>,
}

impl ReclaimHook for DirtyTrackedHook {
  fn on_reclaim(&self, _now_ns: u64) {
    self.ticks.set(self.ticks.get() + 1);
    self.dirty.set(false);
  }

  fn has_reclaim(&self) -> bool {
    self.dirty.get()
  }
}

#[test]
fn clean_live_hook_arms_no_reclaim_tick_until_dirty() {
  let dirty = Rc::new(Cell::new(false));
  let ticks = Rc::new(Cell::new(0));
  let ctx = CoreContext::with_now_ns(0);
  let _enter = ctx.enter();

  // Drain any thread-local task slab state first.
  ctx.advance_time(RECLAIM_INTERVAL_NS);
  ctx.advance_time(2 * RECLAIM_INTERVAL_NS);

  let id = ctx.register_reclaim(Rc::new(DirtyTrackedHook {
    dirty: Rc::clone(&dirty),
    ticks: Rc::clone(&ticks),
  }));
  assert!(!ctx.has_dirty_reclaim());
  assert_eq!(ctx.next_reclaim_ns(), None);
  assert_eq!(ctx.next_wakeup_ns(), None);

  // Becoming dirty arms the 1 Hz deadline on the next park/check without re-registering.
  dirty.set(true);
  assert!(ctx.has_dirty_reclaim());
  assert!(ctx.next_reclaim_ns().is_some());
  assert!(ctx.next_wakeup_ns().is_some());

  let due = ctx.next_reclaim_ns().expect("reclaim deadline armed");
  assert_eq!(ctx.advance_time(due).reclaimed, 1);
  assert_eq!(ticks.get(), 1);
  assert!(!dirty.get());
  assert!(!ctx.has_dirty_reclaim());
  assert_eq!(ctx.next_wakeup_ns(), None);
  assert!(ctx.unregister_reclaim(id));
}

#[test]
fn dead_weak_reclaim_is_auto_pruned_on_single_run_due() {
  let list = ReclaimHookList::new(0, 7);
  let ticks = Rc::new(Cell::new(0));
  let owner = Rc::new(DirtyTrackedHook {
    dirty: Rc::new(Cell::new(true)),
    ticks: Rc::clone(&ticks),
  });
  let slot_id = list.register(Rc::new(WeakReclaim::new(&owner)), 0);
  assert_eq!(list.len(), 1);
  assert!(!list.is_empty());
  assert_eq!(list.next_reclaim_ns(), Some(RECLAIM_INTERVAL_NS));

  drop(owner);
  assert_eq!(list.next_reclaim_ns(), None);
  assert_eq!(list.run_due(RECLAIM_INTERVAL_NS), 0);
  assert_eq!(list.len(), 0);
  assert!(list.is_empty());
  assert_eq!(ticks.get(), 0);
  // Registering after auto-prune issues a fresh generation-tagged handle.
  let owner2 = Rc::new(NoopHook);
  let slot_id2 = list.register(Rc::new(WeakReclaim::new(&owner2)), RECLAIM_INTERVAL_NS);
  assert_ne!(slot_id, slot_id2);
  assert_eq!(list.len(), 1);
  drop(owner2);
  assert_eq!(list.run_due(2 * RECLAIM_INTERVAL_NS), 0);
  assert_eq!(list.len(), 0);
}

struct ManualClock(Rc<Cell<u64>>);

impl Clock for ManualClock {
  fn now_ns(&self) -> u64 {
    self.0.get()
  }
}

struct ParkTimeoutDriver {
  inner: Rc<MockDriver>,
  now: Rc<Cell<u64>>,
  wake_slot: RefCell<Option<Waker>>,
  timeouts: RefCell<Vec<Option<Duration>>>,
  advance_on_park_ns: Cell<u64>,
}

impl IoDriver for ParkTimeoutDriver {
  type Wake = MockWake;

  const CAP: Cap = MockDriver::CAP;

  fn cap(&self) -> Cap {
    self.inner.cap()
  }

  fn flush_submit(&self) -> IoResult<usize> {
    self.inner.flush_submit()
  }

  fn submit_wait(&self, timeout: Option<Duration>) -> IoResult<usize> {
    self.timeouts.borrow_mut().push(timeout);
    let step = self.advance_on_park_ns.get();
    if step > 0 {
      self.now.set(self.now.get().saturating_add(step));
    }
    if let Some(waker) = self.wake_slot.borrow_mut().take() {
      waker.wake();
    }
    Ok(1)
  }

  fn reclaim_idle(&self) {
    self.inner.reclaim_idle();
  }

  fn local_wake(&self) -> Self::Wake {
    self.inner.local_wake()
  }
}

#[test]
fn idle_executor_parks_unbounded_when_live_hooks_report_no_reclaim() {
  let (mock, _wake) = MockDriver::new(&DriverCfg::new()).expect("mock driver");
  let now = Rc::new(Cell::new(0_u64));
  let driver = Rc::new(ParkTimeoutDriver {
    inner: mock,
    now: Rc::clone(&now),
    wake_slot: RefCell::new(None),
    timeouts: RefCell::new(Vec::new()),
    advance_on_park_ns: Cell::new(0),
  });
  let exec = Executor::with_clock(Rc::clone(&driver), ManualClock(Rc::clone(&now)));

  // Drain any thread-local task slab blocks before registering the hook.
  exec.ctx().advance_time(RECLAIM_INTERVAL_NS);
  exec.ctx().advance_time(2 * RECLAIM_INTERVAL_NS);
  now.set(2 * RECLAIM_INTERVAL_NS);

  let dirty = Rc::new(Cell::new(false));
  let ticks = Rc::new(Cell::new(0));
  let id = exec.register_reclaim(Rc::new(DirtyTrackedHook {
    dirty: Rc::clone(&dirty),
    ticks: Rc::clone(&ticks),
  }));

  // Clean live hook: parking once must pass `None` (unbounded sleep, no 1 Hz timer).
  let mut parked_once = false;
  exec.block_on(poll_fn(|cx| {
    if parked_once {
      return Poll::Ready(());
    }
    parked_once = true;
    *driver.wake_slot.borrow_mut() = Some(cx.waker().clone());
    Poll::Pending
  }));
  assert_eq!(*driver.timeouts.borrow(), vec![None]);
  assert_eq!(ticks.get(), 0);

  // Transitioning to dirty arms the 1 Hz reclaim deadline and triggers `on_reclaim`.
  dirty.set(true);
  driver.timeouts.borrow_mut().clear();
  driver.advance_on_park_ns.set(RECLAIM_INTERVAL_NS);
  exec.block_on(poll_fn(|cx| {
    if ticks.get() > 0 {
      return Poll::Ready(());
    }
    *driver.wake_slot.borrow_mut() = Some(cx.waker().clone());
    Poll::Pending
  }));
  assert_eq!(
    *driver.timeouts.borrow(),
    vec![Some(Duration::from_nanos(RECLAIM_INTERVAL_NS))]
  );
  assert_eq!(ticks.get(), 1);
  assert!(!dirty.get());
  assert!(exec.unregister_reclaim(id));
}

type ActionSlot = RefCell<Option<Box<dyn FnMut()>>>;

struct DeferredHook {
  tag: &'static str,
  log: Rc<RefCell<Vec<&'static str>>>,
  action: ActionSlot,
}

impl ReclaimHook for DeferredHook {
  fn on_reclaim(&self, _now_ns: u64) {
    self.log.borrow_mut().push(self.tag);
    let action = self.action.borrow_mut().take();
    if let Some(mut action) = action {
      action();
    }
  }
}

#[test]
fn batch_unregister_visits_linear_weak_entries() {
  for slots in [1024usize, 8192] {
    let list = ReclaimHookList::new(0, 9);
    let mut id_li = Vec::with_capacity(slots);
    for _ in 0..slots {
      id_li.push(list.register(Rc::new(NoopHook), 0));
    }
    assert_eq!(list.len(), slots);
    for id in id_li {
      assert!(list.unregister_id(id));
    }
    assert!(list.is_empty());
    let visits = list.unlink_visits();
    assert!(
      visits <= 4 * slots,
      "batch unregister visited {visits} weak entries for {slots} slots",
    );
  }
}

#[test]
fn callback_removing_successor_skips_it_and_runs_the_reused_slot_once() {
  let ctx = CoreContext::with_now_ns(0);
  let log = Rc::new(RefCell::new(Vec::new()));
  let successor = Rc::new(Cell::new(None::<hio_exec::ReclaimId>));
  let first_action = {
    let log = Rc::clone(&log);
    let successor = Rc::clone(&successor);
    move || {
      let old = successor
        .take()
        .expect("successor id recorded before the tick");
      assert!(hio_exec::unregister_reclaim(old));
      hio_exec::register_reclaim(Rc::new(DeferredHook {
        tag: "reused",
        log: Rc::clone(&log),
        action: RefCell::new(None),
      }));
    }
  };
  let _enter = ctx.enter();
  ctx.register_reclaim(Rc::new(DeferredHook {
    tag: "first",
    log: Rc::clone(&log),
    action: RefCell::new(Some(Box::new(first_action))),
  }));
  let old_id = ctx.register_reclaim(Rc::new(DeferredHook {
    tag: "old",
    log: Rc::clone(&log),
    action: RefCell::new(None),
  }));
  successor.set(Some(old_id));

  assert_eq!(ctx.advance_time(RECLAIM_INTERVAL_NS).reclaimed, 1);
  assert_eq!(
    *log.borrow(),
    ["first"],
    "the successor removed inside the callback must not run"
  );

  log.borrow_mut().clear();
  assert_eq!(ctx.advance_time(2 * RECLAIM_INTERVAL_NS).reclaimed, 2);
  assert_eq!(*log.borrow(), ["first", "reused"]);

  log.borrow_mut().clear();
  assert_eq!(ctx.advance_time(3 * RECLAIM_INTERVAL_NS).reclaimed, 2);
  assert_eq!(
    *log.borrow(),
    ["first", "reused"],
    "the reused slot runs once per tick"
  );
}
