//! Mapping of the executor polling budget from a [`PollMode`].
//!
//! The pure mapping is checked beside a real loop so the setter cannot silently
//! become a no-op.

#![cfg(feature = "std")]

use core::num::NonZeroU8;

use hio_exec::{Executor, MAX_BUSY_POLL_US, PollBudget};
use hio_mock::MockDriver;
use hio_trait::{DriverCfg, PollMode};

#[test]
fn from_mode_maps_every_wait_policy() {
  let interrupt = PollBudget::from_mode(PollMode::Interrupt);
  assert_eq!(interrupt.spin_us, 0);
  assert_eq!(interrupt, PollBudget::interrupt());
  assert_eq!(interrupt, PollBudget::default());

  let busy = PollBudget::from_mode(PollMode::BusyPoll { us: 20 });
  assert_eq!(busy.spin_us, 20);

  // A budget above the documented ceiling is clamped.
  let clamped = PollBudget::from_mode(PollMode::BusyPoll { us: 10_000 });
  assert_eq!(clamped.spin_us, MAX_BUSY_POLL_US);
  assert_eq!(clamped.spin_us, 50);

  // Kernel-reaped modes keep the interrupt budget.
  assert_eq!(
    PollBudget::from_mode(PollMode::SqPoll { idle_us: 1_000 }).spin_us,
    0
  );
  assert_eq!(PollBudget::from_mode(PollMode::IoPoll).spin_us, 0);
}

#[test]
fn coop_budget_is_never_zero() {
  let budget = PollBudget::new(NonZeroU8::MIN, 0);
  assert_eq!(budget.coop.get(), 1);
  assert_eq!(
    PollBudget::new(NonZeroU8::new(61).unwrap(), 0).coop.get(),
    61
  );
  assert_eq!(
    PollBudget::interrupt()
      .with_coop(NonZeroU8::new(16).unwrap())
      .coop
      .get(),
    16
  );
  assert_eq!(PollBudget::interrupt().with_spin_us(30).spin_us, 30);
}

#[test]
fn executor_installs_the_budget() {
  let (driver, _wake) = MockDriver::new(&DriverCfg::new()).expect("mock driver");
  let exec = Executor::new(driver);
  assert_eq!(exec.poll_budget(), PollBudget::interrupt());

  let budget = PollBudget::from_mode(PollMode::BusyPoll { us: 15 });
  exec.set_poll_budget(budget);
  assert_eq!(exec.poll_budget(), budget);
  assert_eq!(exec.block_on(async { 7u8 }), 7);
}
