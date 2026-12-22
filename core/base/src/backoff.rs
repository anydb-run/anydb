//! Fully jittered exponential backoff adapted over `hio_ctrl`.

use core::time::Duration;
use std::time::Instant;

use hio_ctrl::{
  AbortableBackoff as CoreAbortableBackoff, BackoffErr, ExpBackoff, cas_backoff_wait as ctrl_wait,
};
use hio_sync::AbortToken;

use crate::{
  error::{Error, Result},
  timeout::{TimeoutBudget, TimeoutKind},
};

/// Retry loop that races every delay against a [`TimeoutBudget`] and an abort token.
#[derive(Debug)]
pub struct AbortableBackoff<'a> {
  inner: CoreAbortableBackoff<'a>,
  budget: TimeoutBudget,
}

impl<'a> AbortableBackoff<'a> {
  /// Binds a policy to the statement budget and cooperative abort token.
  #[inline]
  pub fn new(cfg: ExpBackoff, budget: TimeoutBudget, abort: &'a AbortToken) -> Self {
    Self {
      inner: CoreAbortableBackoff::new(cfg, budget.effective_deadline(), abort),
      budget,
    }
  }

  /// Number of completed attempts.
  #[inline]
  pub const fn attempt(&self) -> u32 {
    self.inner.attempt()
  }

  /// Returns to attempt zero after a success.
  #[inline]
  pub const fn reset(&mut self) {
    self.inner.reset();
  }

  /// Waits one clamped retry delay and returns the delay actually slept.
  pub async fn wait(&mut self) -> Result<Duration> {
    match self.inner.wait().await {
      Ok(delay) => {
        self.budget.check(Instant::now())?;
        Ok(delay)
      }
      Err(BackoffErr::Aborted) => Err(Error::Canceled),
      Err(BackoffErr::TimedOut) => Err(timeout_error(self.budget)),
    }
  }
}

fn timeout_error(budget: TimeoutBudget) -> Error {
  Error::Timeout(budget.expired_kind_or_default(Instant::now(), TimeoutKind::Statement))
}

/// Sleeps for one bounded retry delay, honouring `budget`.
///
/// Returns [`Error::Timeout`] when the budget already expired before or after
/// the sleep, matching the storage retry contract.
pub async fn cas_backoff_wait(attempt: u32, budget: TimeoutBudget) -> Result<()> {
  ctrl_wait(attempt, budget.effective_deadline())
    .await
    .map_err(|_| timeout_error(budget))
}
