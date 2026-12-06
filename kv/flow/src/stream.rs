//! Deadline-aware combinators for cooperative flow control.
//!
//! No ring buffer and no waker list lives here: deadlines come from
//! [`hio::time::timeout_at`] and cancellation from [`hio::sync::AbortToken`].

use core::future::Future;
use std::time::Instant;

use anydb_base::TimeoutBudget;
use hio::{Either, sync::AbortToken, time::timeout_at};

use crate::{
  error::FlowError,
  retry::{budget_timeout_kind, precheck},
};

/// Waits for `fut` under `budget` and races it against cooperative abort.
pub(crate) async fn with_budget<F: Future>(
  fut: F,
  budget: TimeoutBudget,
  now: Instant,
  abort: Option<&AbortToken>,
) -> Result<F::Output, FlowError> {
  precheck(budget, now, abort)?;
  match budget.effective_deadline() {
    Some(deadline) => {
      let timed = timeout_at(deadline, fut);
      match abort {
        Some(token) => match hio::select(timed, token.aborted()).await {
          Either::Left(Ok(out)) => Ok(out),
          Either::Left(Err(_)) => Err(FlowError::Timeout(budget_timeout_kind(budget, now))),
          Either::Right(()) => Err(FlowError::Canceled),
        },
        None => timed
          .await
          .map_err(|_| FlowError::Timeout(budget_timeout_kind(budget, now))),
      }
    }
    None => match abort {
      Some(token) => match hio::select(fut, token.aborted()).await {
        Either::Left(out) => Ok(out),
        Either::Right(()) => Err(FlowError::Canceled),
      },
      None => Ok(fut.await),
    },
  }
}
