//! Schema convergence clock extrapolation and jittered fallback backoff.

use std::time::Duration;

use anydb_base::{TSO_LOGICAL_BIT, now_instant};
use anydb_ddl::{ConvergenceClock, convergence_backoff};
use hio_exec::CoreContext;

/// Physical-millisecond step of one packed TSO.
const TSO_MS_STEP: u64 = 1_u64 << TSO_LOGICAL_BIT;
/// Initial fallback rescan interval while a convergence barrier waits.
const POLL_BASE_MS: u64 = 50;
/// Maximum fallback rescan interval under exponential backoff.
const POLL_MAX_MS: u64 = 1_000;

#[test]
fn convergence_backoff_draws_jittered_delays_within_the_poll_cap() {
  let policy = convergence_backoff();
  assert_eq!(policy.base_us(), POLL_BASE_MS * 1_000);
  assert_eq!(policy.cap_us(), POLL_MAX_MS * 1_000);
  let mut backoff = policy.state();
  for attempt in 0..12_u32 {
    let delay = backoff.next_delay();
    assert!(delay >= Duration::from_micros(1));
    assert!(delay <= Duration::from_micros(policy.ceiling_us(attempt)));
  }
  assert!(backoff.attempt() > 0);
  backoff.reset();
  assert_eq!(backoff.attempt(), 0);
}

/// Virtual clock origin chosen for the convergence extrapolation test.
const START_NS: u64 = 1_000_000_000;
/// Elapsed virtual time driven into the wheel by the extrapolation test.
const ELAPSED_NS: u64 = 25_000_000;

#[test]
fn convergence_clock_extrapolates_on_the_executor_virtual_clock() {
  let ctx = CoreContext::with_now_ns(START_NS);
  let _enter = ctx.enter();
  let start_ts = 5_000_u64 << TSO_LOGICAL_BIT;
  let clock = ConvergenceClock::new(start_ts, now_instant());
  assert_eq!(clock.now(), (start_ts, 5_000));
  // The wheel treats a same or earlier reading as a no-op, so extrapolation
  // stays at the anchor timestamp.
  ctx.advance_time(START_NS);
  assert_eq!(clock.now(), (start_ts, 5_000));
  ctx.advance_time(START_NS - 100_000_000);
  assert_eq!(clock.now(), (start_ts, 5_000));
  // The wheel expects an absolute instant, so the target is the anchor plus the
  // desired elapsed span.
  ctx.advance_time(START_NS + ELAPSED_NS);
  let (ts, now_ms) = clock.now();
  assert_eq!(now_ms, 5_025);
  assert_eq!(ts, start_ts + 25 * TSO_MS_STEP);
}
