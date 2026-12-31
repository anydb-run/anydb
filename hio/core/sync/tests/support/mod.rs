//! Deterministic waker probe shared by the `hio_sync` integration tests.
//!
//! Every waker is a plain `Rc<Probe>` made of `Cell` counters, so wake, drop,
//! clone and re-entrant callback counts are exact and allocation only happens in
//! the test harness. Each hook runs from a real waker callback, so the tests
//! exercise the re-entrancy that the primitives must survive without `RefCell`
//! aliasing.

use std::{
  cell::Cell,
  future::Future,
  pin::Pin,
  ptr,
  rc::Rc,
  task::{Context, Poll, RawWaker, RawWakerVTable, Waker},
};

/// Panic message of a probe waker configured to panic on wake.
pub const PROBE_PANIC_MSG: &str = "probe waker asked to panic";

/// Hook run from the probe waker and passed the stored argument.
pub type Hook = unsafe fn(*const ());

/// Shared state behind a probed waker.
pub struct Probe {
  /// Number of times the waker was woken.
  pub wake_cnt: Cell<usize>,
  /// Number of times a probe waker was dropped.
  pub drop_cnt: Cell<usize>,
  /// Number of times a probe waker was cloned.
  pub clone_cnt: Cell<usize>,
  /// Callback run from `clone`.
  pub clone_hook: Cell<Option<Hook>>,
  /// Callback run from `wake` and `wake_by_ref`.
  pub wake_hook: Cell<Option<Hook>>,
  /// Callback run from the probe destructor.
  pub drop_hook: Cell<Option<Hook>>,
  /// Argument passed to every hook.
  pub arg: Cell<*const ()>,
  /// Makes `wake` panic, which exercises the wake path under unwind.
  pub panic_on_wake: Cell<bool>,
}

impl Probe {
  /// Creates an idle probe.
  pub fn new() -> Self {
    Self {
      wake_cnt: Cell::new(0),
      drop_cnt: Cell::new(0),
      clone_cnt: Cell::new(0),
      clone_hook: Cell::new(None),
      wake_hook: Cell::new(None),
      drop_hook: Cell::new(None),
      arg: Cell::new(ptr::null()),
      panic_on_wake: Cell::new(false),
    }
  }

  /// Runs `hook` with the stored argument when the test installed one.
  pub fn run_hook(hook: &Cell<Option<Hook>>, arg: *const ()) {
    if let Some(func) = hook.get() {
      // SAFETY: the test installs a hook together with an argument that stays
      // valid until the probe waker is dropped.
      unsafe { func(arg) };
    }
  }
}

/// Clones the probe waker.
unsafe fn probe_clone(data: *const ()) -> RawWaker {
  // SAFETY: `data` points to a live `Rc<Probe>` owned by the caller's waker;
  // incrementing the strong count hands the new waker its own count.
  unsafe { Rc::increment_strong_count(data.cast::<Probe>()) };
  // SAFETY: the pointer still owns a live probe for the whole call.
  let probe = unsafe { &*data.cast::<Probe>() };
  probe.clone_cnt.set(probe.clone_cnt.get() + 1);
  Probe::run_hook(&probe.clone_hook, probe.arg.get());
  RawWaker::new(data, &PROBE_VTABLE)
}

/// Wakes the probe waker, consuming one strong reference.
unsafe fn probe_wake(data: *const ()) {
  // SAFETY: `data` owns one strong count of `Rc<Probe>`, which this call
  // consumes.
  let probe = unsafe { Rc::from_raw(data.cast::<Probe>()) };
  probe.wake_cnt.set(probe.wake_cnt.get() + 1);
  assert!(!probe.panic_on_wake.get(), "{}", PROBE_PANIC_MSG);
  Probe::run_hook(&probe.wake_hook, probe.arg.get());
}

/// Wakes the probe waker without consuming a strong reference.
unsafe fn probe_wake_ref(data: *const ()) {
  // SAFETY: `data` points to a live `Rc<Probe>` still owned by the caller's
  // waker, so only a shared borrow is formed.
  let probe = unsafe { &*data.cast::<Probe>() };
  probe.wake_cnt.set(probe.wake_cnt.get() + 1);
  assert!(!probe.panic_on_wake.get(), "{}", PROBE_PANIC_MSG);
  Probe::run_hook(&probe.wake_hook, probe.arg.get());
}

/// Drops one strong reference of the probe waker.
unsafe fn probe_drop(data: *const ()) {
  // SAFETY: `data` owns one strong count of `Rc<Probe>`, which this call
  // consumes.
  let probe = unsafe { Rc::from_raw(data.cast::<Probe>()) };
  probe.drop_cnt.set(probe.drop_cnt.get() + 1);
  Probe::run_hook(&probe.drop_hook, probe.arg.get());
}

/// Vtable of the probe waker.
static PROBE_VTABLE: RawWakerVTable =
  RawWakerVTable::new(probe_clone, probe_wake, probe_wake_ref, probe_drop);

/// Builds one probe waker and the shared state behind it.
pub fn probe_waker() -> (Waker, Rc<Probe>) {
  let probe = Rc::new(Probe::new());
  let raw = RawWaker::new(Rc::into_raw(Rc::clone(&probe)).cast::<()>(), &PROBE_VTABLE);
  // SAFETY: the raw waker owns one strong count of `probe` and the vtable
  // functions uphold the `RawWaker` contract.
  let waker = unsafe { Waker::from_raw(raw) };
  (waker, probe)
}

/// Polls `fut` once with `waker`.
pub fn poll_once<F: Future>(fut: Pin<&mut F>, waker: &Waker) -> Poll<F::Output> {
  fut.poll(&mut Context::from_waker(waker))
}
