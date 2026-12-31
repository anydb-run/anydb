//! Deterministic MockClock coverage for pure backoff and deadline decisions.

use core::time::Duration;

use hio_ctrl::{
  BackoffErr, BackoffPlan, Clock, DeadlineNs, ExpBackoff, MockClock, clamp_backoff_wait,
  plan_backoff_wait,
};

#[test]
fn mock_clock_drives_deadline_ns_checks_without_host_time() {
  let clock = MockClock::new(1_000);
  assert_eq!(Clock::now_ns(&clock), 1_000);
  assert_eq!(clock.now_ns(), 1_000);

  let deadline = DeadlineNs::at(5_000);
  assert!(!deadline.is_expired_at(&clock));
  assert_eq!(deadline.check_at(&clock), Ok(()));
  assert_eq!(deadline.remaining_ns_at(&clock), Some(4_000));
  assert_eq!(
    deadline.remaining_at(&clock),
    Some(Duration::from_nanos(4_000))
  );
  assert_eq!(deadline.remaining_ms_at(&clock), Some(0));
  assert_eq!(
    deadline.clamp_delay_at(&clock, Duration::from_nanos(6_000)),
    (Duration::from_nanos(4_000), true)
  );
  assert_eq!(
    deadline.clamp_delay_at(&clock, Duration::from_nanos(2_000)),
    (Duration::from_nanos(2_000), false)
  );

  clock.advance_ns(3_000);
  assert_eq!(deadline.remaining_ns_at(&clock), Some(1_000));
  clock.advance(Duration::from_micros(1));
  assert!(deadline.is_expired_at(&clock));
  assert_eq!(deadline.check_at(&clock), Err(hio_ctrl::DeadlineElapsed));
  assert_eq!(deadline.remaining_ns_at(&clock), Some(0));

  let far = DeadlineNs::at(60_000_000);
  assert_eq!(far.remaining_ms_at(&clock), Some(59));
  assert!(!DeadlineNs::EMPTY.is_expired_at(&clock));
  assert_eq!(DeadlineNs::EMPTY.remaining_at(&clock), None);
}

#[test]
fn clamp_backoff_wait_is_exact_under_mock_clock() {
  let clock = MockClock::new(0);
  let deadline = DeadlineNs::at(5_000);
  let delay = Duration::from_nanos(2_500);

  assert_eq!(
    clamp_backoff_wait(deadline, &clock, delay),
    Ok(BackoffPlan {
      delay: Duration::from_nanos(2_500),
      clamped: false,
    })
  );

  clock.set(3_000);
  assert_eq!(
    clamp_backoff_wait(deadline, &clock, delay),
    Ok(BackoffPlan {
      delay: Duration::from_nanos(2_000),
      clamped: true,
    })
  );

  clock.set(5_000);
  assert_eq!(
    clamp_backoff_wait(deadline, &clock, delay),
    Err(BackoffErr::TimedOut)
  );

  assert_eq!(
    clamp_backoff_wait(DeadlineNs::EMPTY, &clock, delay),
    Ok(BackoffPlan {
      delay,
      clamped: false,
    })
  );
}

#[test]
fn planned_backoff_replays_deterministically_on_mock_clock() {
  // A one-microsecond policy draws the same delay on every attempt.
  let cfg = ExpBackoff::new(1, 1, 0);
  let deadline = DeadlineNs::at(5_000);

  let run = || {
    let clock = MockClock::new(0);
    let mut state = cfg.state();
    let mut trace = Vec::new();
    loop {
      match plan_backoff_wait(&mut state, deadline, &clock) {
        Ok(plan) => {
          trace.push((clock.now_ns(), plan.delay.as_nanos() as u64, plan.clamped));
          clock.advance(plan.delay);
        }
        Err(err) => {
          trace.push((clock.now_ns(), 0, err == BackoffErr::TimedOut));
          break;
        }
      }
    }
    (trace, state.attempt(), clock.now_ns())
  };

  let (trace, attempt, end_ns) = run();
  let expected = vec![
    (0, 1_000, false),
    (1_000, 1_000, false),
    (2_000, 1_000, false),
    (3_000, 1_000, false),
    (4_000, 1_000, true),
    (5_000, 0, true),
  ];
  assert_eq!(trace, expected);
  assert_eq!(attempt, 5);
  assert_eq!(end_ns, 5_000);
  assert_eq!(run(), (expected, 5, 5_000));
}
