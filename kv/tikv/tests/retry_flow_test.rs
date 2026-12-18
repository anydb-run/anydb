//! Retry classification, budget clamping and cancellation against the mock
//! runtime.

use std::{
  cell::Cell,
  error, io,
  rc::Rc,
  time::{Duration, Instant},
};

use anydb_base::{Error as BaseError, FlowError, TimeoutBudget, TimeoutKind};
use anydb_kv::{RetryCfg, RetryClass, RetryFailure, retry_delay, run_with_retry};
use hio::{MockRuntime, sync::AbortSource, time::sleep};

type TestResult = Result<(), Box<dyn error::Error>>;

fn cfg(base_ms: u64, max_ms: u64, max_attempt: u32) -> RetryCfg {
  RetryCfg {
    base_delay: Duration::from_millis(base_ms),
    max_delay: Duration::from_millis(max_ms),
    max_attempt,
    jitter_pct: 0,
  }
}

#[test]
fn retry_retryable_class_until_success() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let source = AbortSource::new();
    let token = source.token();
    let attempt = Cell::new(0u32);
    let out = run_with_retry(
      cfg(1, 4, 5),
      TimeoutBudget::empty(),
      Some(&token),
      Instant::now,
      || {
        attempt.set(attempt.get() + 1);
        let n = attempt.get();
        async move {
          if n < 3 {
            Err(RetryFailure::new(
              RetryClass::RegionStale,
              FlowError::Closed,
            ))
          } else {
            Ok(n)
          }
        }
      },
    )
    .await?;
    assert_eq!(out, 3);
    assert_eq!(attempt.get(), 3);
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn fatal_class_returns_immediately() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let source = AbortSource::new();
    let token = source.token();
    let attempt = Cell::new(0u32);
    let out = run_with_retry(
      cfg(1, 4, 8),
      TimeoutBudget::empty(),
      Some(&token),
      Instant::now,
      || {
        attempt.set(attempt.get() + 1);
        async { Err::<u32, _>(RetryFailure::new(RetryClass::Fatal, FlowError::Closed)) }
      },
    )
    .await;
    match out {
      Err(FlowError::Closed) => {}
      _ => return Err(io::Error::other("expected a fatal error").into()),
    }
    assert_eq!(attempt.get(), 1);
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn attempt_limit_reports_exhaustion() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let source = AbortSource::new();
    let token = source.token();
    let attempt = Cell::new(0u32);
    let out = run_with_retry(
      cfg(1, 2, 3),
      TimeoutBudget::empty(),
      Some(&token),
      Instant::now,
      || {
        attempt.set(attempt.get() + 1);
        async {
          Err::<u32, _>(RetryFailure::new(
            RetryClass::ServerIsBusy { backoff_ms: 0 },
            FlowError::Closed,
          ))
        }
      },
    )
    .await;
    // The last failure is returned unchanged so the caller keeps its root cause.
    assert!(matches!(out, Err(FlowError::Closed)));
    assert_eq!(attempt.get(), 3);
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn expired_budget_maps_to_exact_sqlstate() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let source = AbortSource::new();
    let token = source.token();
    let past = Instant::now();
    let case_li = [
      (TimeoutBudget::new(Some(past), None, None), "57014"),
      (TimeoutBudget::new(None, Some(past), None), "25P04"),
      (TimeoutBudget::new(None, None, Some(past)), "55P03"),
    ];
    for (budget, sqlstate) in case_li {
      let out = run_with_retry(cfg(1, 2, 8), budget, Some(&token), Instant::now, || async {
        Ok::<u32, RetryFailure>(1)
      })
      .await;
      match out {
        Err(FlowError::Timeout(kind)) => assert_eq!(kind.sqlstate(), sqlstate),
        _ => return Err(io::Error::other("expected budget timeout").into()),
      }
    }
    let base: BaseError = FlowError::Timeout(TimeoutKind::Lock).into();
    assert_eq!(base.sqlstate(), "55P03");
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn backoff_never_overshoots_remaining_budget() {
  let cfg = cfg(100, 10_000, 10);
  // `attempt` is one-based: the first retry waits the base delay exactly.
  let busy = RetryClass::ServerIsBusy { backoff_ms: 0 };
  assert_eq!(
    retry_delay(cfg, busy, 1, None),
    Some(Duration::from_millis(100))
  );
  assert_eq!(
    retry_delay(cfg, busy, 2, None),
    Some(Duration::from_millis(200))
  );
  assert_eq!(
    retry_delay(cfg, busy, 3, None),
    Some(Duration::from_millis(400))
  );

  let remain = Duration::from_millis(7);
  let delay = retry_delay(cfg, busy, 5, Some(remain));
  assert!(delay.is_some_and(|d| !d.is_zero() && d <= remain));
  assert_eq!(retry_delay(cfg, RetryClass::Fatal, 1, Some(remain)), None);
  assert_eq!(retry_delay(cfg, busy, 1, Some(Duration::ZERO)), None);

  let first = retry_delay(cfg, RetryClass::TransientIo, 1, None);
  let later = retry_delay(cfg, RetryClass::TransientIo, 3, None);
  assert!(first < later);
  assert!(later.is_some_and(|d| d <= Duration::from_millis(10_000)));
}

#[test]
fn budget_stops_retry_with_deadline_kind() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let source = AbortSource::new();
    let token = source.token();
    let now = Cell::new(Instant::now());
    let deadline = now.get() + Duration::from_millis(5);
    let attempt = Cell::new(0u32);
    let out = run_with_retry(
      cfg(1, 2, 100),
      TimeoutBudget::new(Some(deadline), None, None),
      Some(&token),
      || now.get(),
      || {
        attempt.set(attempt.get() + 1);
        // The injected clock jumps past the deadline before the failure is
        // classified, so the loop observes a genuinely expired budget.
        now.set(now.get() + Duration::from_millis(6));
        async {
          Err::<u32, _>(RetryFailure::new(
            RetryClass::TransientIo,
            FlowError::Closed,
          ))
        }
      },
    )
    .await;
    match out {
      Err(FlowError::Timeout(kind)) => assert_eq!(kind, TimeoutKind::Statement),
      _ => return Err(io::Error::other("expected the budget to stop retries").into()),
    }
    assert!(attempt.get() < 100);
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn abort_cancels_the_backoff_sleep() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let source = Rc::new(AbortSource::new());
    let token = source.token();
    let flag = Rc::clone(&source);
    hio::spawn_local(async move {
      sleep(Duration::from_millis(2)).await;
      flag.abort();
    })
    .detach();
    let out = run_with_retry(
      cfg(50, 50, 10),
      TimeoutBudget::empty(),
      Some(&token),
      Instant::now,
      || async {
        Err::<u32, _>(RetryFailure::new(
          RetryClass::ServerIsBusy { backoff_ms: 0 },
          FlowError::Closed,
        ))
      },
    )
    .await;
    assert!(matches!(out, Err(FlowError::Canceled)));
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn zero_attempt_budget_never_calls_op() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let source = AbortSource::new();
    let token = source.token();
    let attempt = Cell::new(0u32);
    let out = run_with_retry(
      cfg(1, 2, 0),
      TimeoutBudget::empty(),
      Some(&token),
      Instant::now,
      || {
        attempt.set(attempt.get() + 1);
        async { Ok::<u32, RetryFailure>(1) }
      },
    )
    .await;
    assert!(matches!(out, Err(FlowError::RetryExhausted)));
    assert_eq!(attempt.get(), 0);
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn undetermined_result_is_returned_without_replay() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let source = AbortSource::new();
    let token = source.token();
    let attempt = Cell::new(0u32);
    let out = run_with_retry(
      cfg(1, 2, 8),
      TimeoutBudget::empty(),
      Some(&token),
      Instant::now,
      || {
        attempt.set(attempt.get() + 1);
        async {
          Err::<u32, _>(RetryFailure::new(
            RetryClass::UndeterminedResult,
            FlowError::Closed,
          ))
        }
      },
    )
    .await;
    match out {
      Err(FlowError::Closed) => {}
      _ => return Err(io::Error::other("expected the undetermined write error").into()),
    }
    assert_eq!(attempt.get(), 1);
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn jitter_spreads_retry_at_the_delay_ceiling() -> TestResult {
  let cfg = RetryCfg {
    base_delay: Duration::from_millis(100),
    max_delay: Duration::from_millis(100),
    max_attempt: 10,
    jitter_pct: 50,
  };
  let mut seen_lower = false;
  for _ in 0..64 {
    let delay = retry_delay(cfg, RetryClass::ServerIsBusy { backoff_ms: 0 }, 8, None)
      .ok_or(io::Error::other("delay must exist"))?;
    assert!(delay <= Duration::from_millis(100));
    seen_lower |= delay < Duration::from_millis(100);
  }
  assert!(seen_lower, "jitter must survive the max_delay ceiling");
  Ok(())
}

#[test]
fn server_is_busy_honors_the_reported_wait() {
  let cfg = cfg(1, 10_000, 10);
  assert_eq!(
    retry_delay(cfg, RetryClass::ServerIsBusy { backoff_ms: 250 }, 1, None),
    Some(Duration::from_millis(250))
  );
  // The server wait is still capped by the policy ceiling.
  assert_eq!(
    retry_delay(
      cfg,
      RetryClass::ServerIsBusy { backoff_ms: 99_999 },
      1,
      None
    ),
    Some(Duration::from_millis(10_000))
  );
  // And by the caller's remaining budget.
  let remain = Duration::from_millis(7);
  assert_eq!(
    retry_delay(
      cfg,
      RetryClass::ServerIsBusy { backoff_ms: 250 },
      1,
      Some(remain)
    ),
    Some(remain)
  );
}

#[test]
fn retry_matrix_classifies_tikv9_recovery_class() {
  for class in [
    RetryClass::MaxTimestampNotSynced,
    RetryClass::ReadIndexNotReady,
    RetryClass::DiskFull {
      allowed_on_almost_full: true,
    },
  ] {
    assert!(class.is_retryable(), "{class:?} must be retryable");
  }
  assert!(!RetryClass::Fatal.is_retryable());
  // An undetermined write may already have committed; it is never replayed.
  assert!(!RetryClass::UndeterminedResult.is_retryable());
  // An unready replica keeps the caller's routing mode instead of being
  // downgraded to a leader read, so replaying it can never make progress.
  assert!(!RetryClass::DataIsNotReady.is_retryable());
  // A store that rejects almost-full writes must not burn the retry budget.
  assert!(
    !RetryClass::DiskFull {
      allowed_on_almost_full: false
    }
    .is_retryable()
  );
  let cfg = cfg(1, 1_000, 10);
  assert_eq!(retry_delay(cfg, RetryClass::DataIsNotReady, 1, None), None);
  assert_eq!(
    retry_delay(cfg, RetryClass::UndeterminedResult, 3, None),
    None
  );
  assert_eq!(
    retry_delay(
      cfg,
      RetryClass::DiskFull {
        allowed_on_almost_full: false
      },
      3,
      None
    ),
    None
  );
}

#[test]
fn budget_timeout_is_not_retryable() {
  // A fired deadline cannot be replayed under the same budget; only a closed
  // stream is treated as transiently retryable.
  assert!(!FlowError::Timeout(TimeoutKind::Statement).is_retryable());
  assert!(!FlowError::Timeout(TimeoutKind::Transaction).is_retryable());
  assert!(FlowError::Closed.is_retryable());
  assert!(!FlowError::Canceled.is_retryable());
  assert!(!FlowError::RetryExhausted.is_retryable());
}

#[test]
fn budget_deadline_aborts_a_blocking_operation() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let source = AbortSource::new();
    let token = source.token();
    let now = Instant::now();
    let deadline = now + Duration::from_millis(3);
    let out = run_with_retry(
      cfg(1, 2, 8),
      TimeoutBudget::new(Some(deadline), None, None),
      Some(&token),
      Instant::now,
      || async {
        sleep(Duration::from_millis(50)).await;
        Ok::<u32, RetryFailure>(1)
      },
    )
    .await;
    match out {
      Err(FlowError::Timeout(kind)) => assert_eq!(kind, TimeoutKind::Statement),
      _ => return Err(io::Error::other("expected the deadline to abort the operation").into()),
    }
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn abort_token_cancels_a_running_operation() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let source = Rc::new(AbortSource::new());
    let token = source.token();
    let flag = Rc::clone(&source);
    hio::spawn_local(async move {
      sleep(Duration::from_millis(1)).await;
      flag.abort();
    })
    .detach();
    let out = run_with_retry(
      cfg(1, 2, 8),
      TimeoutBudget::empty(),
      Some(&token),
      Instant::now,
      || async {
        sleep(Duration::from_millis(50)).await;
        Ok::<u32, RetryFailure>(1)
      },
    )
    .await;
    assert!(matches!(out, Err(FlowError::Canceled)));
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}

#[test]
fn expired_budget_stops_before_the_first_attempt() -> TestResult {
  let rt = MockRuntime::new()?;
  rt.block_on(async {
    let at = Instant::now();
    // The statement deadline already passed, so no attempt may be issued.
    let budget = TimeoutBudget::new(Some(at), None, None);
    let attempt = Cell::new(0u32);
    let out = run_with_retry(
      cfg(1, 4, 8),
      budget,
      None,
      || at,
      || {
        attempt.set(attempt.get() + 1);
        async { Ok::<u32, RetryFailure<FlowError>>(1) }
      },
    )
    .await;
    match out {
      Err(FlowError::Timeout(TimeoutKind::Statement)) => {}
      _ => return Err(io::Error::other("expected an immediate statement timeout").into()),
    }
    assert_eq!(attempt.get(), 0);
    Ok::<(), Box<dyn error::Error>>(())
  })?;
  Ok(())
}
