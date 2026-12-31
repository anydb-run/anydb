//! Regression tests for GV3_22: executor cadence timing must keep working when
//! no `hio` executor context is entered.

use std::{error, time::Duration};

use anydb_ddl::{cadence_due, cadence_now};

type TestResult<T = ()> = Result<T, Box<dyn error::Error>>;

/// Renewal interval of online backfill and flashback GC barriers.
const BARRIER_RENEW_MS: u64 = 300_000;
/// Wall-clock interval between two durable backfill checkpoints.
const CHECKPOINT_INTERVAL_MS: u64 = 2_000;

#[test]
fn cadence_clock_reads_without_executor_context() -> TestResult {
  let before = cadence_now();
  let after = cadence_now();
  if after < before {
    return Err("monotonic cadence clock moved backwards".into());
  }
  Ok(())
}

#[test]
fn barrier_renewal_threshold_is_reached_without_executor_context() -> TestResult {
  let started = cadence_now();
  let below = started + Duration::from_millis(BARRIER_RENEW_MS - 1);
  let at = started + Duration::from_millis(BARRIER_RENEW_MS);
  let above = started + Duration::from_millis(BARRIER_RENEW_MS + 1);
  if cadence_due(started, below, BARRIER_RENEW_MS) {
    return Err("renewal fired before its threshold".into());
  }
  if !cadence_due(started, at, BARRIER_RENEW_MS) {
    return Err("renewal skipped exactly at its threshold".into());
  }
  if !cadence_due(started, above, BARRIER_RENEW_MS) {
    return Err("renewal skipped past its threshold".into());
  }
  Ok(())
}

#[test]
fn checkpoint_interval_is_reached_without_executor_context() -> TestResult {
  let started = cadence_now();
  let below = started + Duration::from_millis(CHECKPOINT_INTERVAL_MS - 1);
  let at = started + Duration::from_millis(CHECKPOINT_INTERVAL_MS);
  let above = started + Duration::from_millis(CHECKPOINT_INTERVAL_MS + 1);
  if cadence_due(started, below, CHECKPOINT_INTERVAL_MS) {
    return Err("checkpoint fired before its interval".into());
  }
  if !cadence_due(started, at, CHECKPOINT_INTERVAL_MS) {
    return Err("checkpoint skipped exactly at its interval".into());
  }
  if !cadence_due(started, above, CHECKPOINT_INTERVAL_MS) {
    return Err("checkpoint skipped past its interval".into());
  }
  Ok(())
}
