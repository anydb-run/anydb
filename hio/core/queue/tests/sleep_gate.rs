//! Sleep gate transitions, the single-edge claim and the in-flight claim.

use hio_queue::{STATE_ARMED, STATE_IDLE, STATE_PENDING, STATE_SIGNALED, SleepGate};

#[test]
fn arm_signal_and_reset_follow_the_single_edge() {
  let gate = SleepGate::new();
  assert_eq!(gate.state(), STATE_IDLE);
  assert_eq!(gate.try_signal(|| Ok::<_, ()>(())), None);
  gate.arm();
  let result = gate.try_signal(|| {
    assert_eq!(gate.state(), STATE_PENDING);
    assert!(!gate.signal_now());
    assert_eq!(gate.try_signal(|| Ok::<_, ()>(())), None);
    Ok::<_, ()>(())
  });
  assert_eq!(result, Some(Ok(())));
  assert_eq!(gate.state(), STATE_SIGNALED);
  gate.reset_idle();
  assert_eq!(gate.state(), STATE_IDLE);
}

#[test]
fn a_failed_signal_returns_the_edge_to_the_waiter() {
  let gate = SleepGate::new();
  gate.arm();
  assert_eq!(gate.try_signal(|| Err(42)), Some(Err(42)));
  assert_eq!(gate.state(), STATE_ARMED);
  assert!(gate.signal_now());
  assert!(!gate.signal_now());
  assert_eq!(gate.state(), STATE_SIGNALED);
}

#[test]
fn settling_a_signal_ignores_a_released_waiter() {
  let gate = SleepGate::new();
  for outcome in [Ok(()), Err(())] {
    gate.arm();
    let result = gate.try_signal(|| {
      gate.reset_idle();
      outcome
    });
    assert_eq!(result, Some(outcome));
    assert_eq!(gate.state(), STATE_IDLE);
  }
}
