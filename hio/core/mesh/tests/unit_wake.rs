//! Race and unwind regression tests for [`CoreWakeGate`].

use core::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::{
  panic::{AssertUnwindSafe, catch_unwind},
  sync::{Arc, Barrier},
  thread,
};

use hio_exec::{CORE_NOTIFIED, CORE_PENDING, CORE_SLEEPING, CoreState};
use hio_mesh::CoreWakeGate;
use hio_trait::{CoreId, IoError, IoResult, RemoteWake};

/// Remote wake handle that panics on its first call and succeeds afterwards.
#[derive(Clone)]
struct PanicOnce {
  panicked: Arc<AtomicBool>,
}

impl RemoteWake for PanicOnce {
  fn wake(&self) -> IoResult<()> {
    if !self.panicked.swap(true, Ordering::AcqRel) {
      panic!("the first user wake panics");
    }
    Ok(())
  }

  fn wake_from_core(&self, _from: CoreId) -> IoResult<()> {
    self.wake()
  }
}

/// A panicking user wake must return the claim to `CORE_SLEEPING`, so a later
/// producer can claim the edge and deliver the wake instead of spinning in
/// `await_claim` forever.
#[cfg(panic = "unwind")]
#[test]
fn a_panicking_wake_rolls_the_claim_back() {
  let state = CoreState::new();
  let gate = CoreWakeGate::new_with_state(
    PanicOnce {
      panicked: Arc::new(AtomicBool::new(false)),
    },
    state,
  );
  assert!(gate.prepare_sleep(|| false));
  let unwound = catch_unwind(AssertUnwindSafe(|| gate.notify()));
  assert!(unwound.is_err(), "the user wake must panic");
  assert_eq!(
    gate.state(),
    CORE_SLEEPING,
    "a panicking wake must release the claim"
  );
  gate
    .notify()
    .expect("the next producer delivers the released claim");
  assert_eq!(gate.state(), CORE_NOTIFIED);
  gate.finish_sleep();
}

/// The first wake reaches the consumer before its callback returns. The next
/// wake belongs to a later sleep and fails after the first callback settles.
#[derive(Clone)]
struct DelayedWake(Arc<WakeRace>);

struct WakeRace {
  old: Barrier,
  new: Barrier,
  count: AtomicUsize,
  outcome: fn() -> IoResult<()>,
}

impl RemoteWake for DelayedWake {
  fn wake(&self) -> IoResult<()> {
    let race = &self.0;
    match race.count.fetch_add(1, Ordering::Relaxed) {
      0 => {
        race.old.wait();
        race.old.wait();
        (race.outcome)()
      }
      1 => {
        race.new.wait();
        race.new.wait();
        Err(IoError::closed())
      }
      _ => Ok(()),
    }
  }
}

fn check_late_wake(outcome: fn() -> IoResult<()>) -> thread::Result<IoResult<()>> {
  let race = Arc::new(WakeRace {
    old: Barrier::new(2),
    new: Barrier::new(2),
    count: AtomicUsize::new(0),
    outcome,
  });
  let gate = CoreWakeGate::new(DelayedWake(Arc::clone(&race)));
  thread::scope(|scope| {
    assert!(gate.prepare_sleep(|| false));
    let old = scope.spawn(|| gate.notify());
    race.old.wait();
    // A consumer may leave on either a delivered or an unrelated wake.
    gate.finish_sleep();
    for _ in 0..3 {
      assert!(!gate.prepare_sleep(|| true));
    }
    assert!(gate.prepare_sleep(|| false));
    let new = scope.spawn(|| gate.notify_from(CoreId(1)));
    race.new.wait();
    race.old.wait();
    let result = old.join();
    let pending = gate.state();
    race.new.wait();
    assert!(new.join().expect("join").is_err());
    assert_eq!(pending, CORE_PENDING);
    assert_eq!(gate.state(), CORE_SLEEPING);
    gate.notify().expect("retry");
    assert_eq!(race.count.load(Ordering::Relaxed), 3);
    assert_eq!(gate.state(), CORE_NOTIFIED);
    gate.finish_sleep();
    result
  })
}

#[test]
fn late_delivery_does_not_confirm_a_new_claim() {
  check_late_wake(|| Ok(()))
    .expect("join")
    .expect("first wake");
}

#[test]
fn late_failure_does_not_release_a_new_claim() {
  assert!(
    check_late_wake(|| Err(IoError::closed()))
      .expect("join")
      .is_err()
  );
}

#[cfg(panic = "unwind")]
#[test]
fn late_unwind_does_not_release_a_new_claim() {
  assert!(check_late_wake(|| panic!("old wake")).is_err());
}
