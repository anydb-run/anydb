//! Usage of the tri-state wake flag and two-stage backoff budget.
//!
//! `AwakeFlag` distinguishes awake, waking-in-flight, and notified states; the
//! return value of `mark_notified` tells the sender whether a syscall is needed,
//! while `Backoff` drives the progression from spinning to yielding.

use hio_queue::{AwakeFlag, Backoff, BackoffCfg};

fn main() {
  let flag = AwakeFlag::new();
  // Target is already awake: caller does not need a syscall.
  assert!(flag.mark_notified());

  // Target publishes IDLE before sleeping and observes whether a wake raced.
  let raced = flag.reset_to_idle();
  assert!(raced);

  // Target clears the pending notification once woken.
  flag.set_awake();

  // Two-stage budget: `spin` consumes only the spin phase, then `snooze`
  // advances past the spin limit into the yield phase.
  let mut backoff = Backoff::with_cfg(BackoffCfg::new(2, 2));
  backoff.spin();
  backoff.spin();
  assert!(!backoff.is_done());
  backoff.snooze();
  assert!(backoff.is_done());
  // Once exhausted, further `snooze` calls only yield without advancing steps.
  backoff.snooze();
  assert!(backoff.is_done());
}
