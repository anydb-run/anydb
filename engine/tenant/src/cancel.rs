//! Joint statement-budget and abort cancellation for one storage round trip.

use core::future::Future;
use std::time::Instant;

use anydb_base::{TimeoutBudget, TimeoutKind};
use hio::{Either, select, time::sleep};
use hio_sync::AbortToken;

use crate::error::{Error, Result};

/// Reason carried by one cancellation race.
enum Cancel {
  /// The caller aborted the operation.
  Aborted,
  /// The statement budget expired.
  Expired,
}

impl Cancel {
  /// Converts the cancellation into the matching error.
  fn into_error(self, budget: TimeoutBudget) -> Error {
    match self {
      Self::Aborted => Error::Canceled,
      Self::Expired => Error::Timeout(
        budget
          .expired_kind(Instant::now())
          .unwrap_or(TimeoutKind::Statement),
      ),
    }
  }
}

/// Waits for either the budget deadline or the abort token.
async fn cancel_signal(budget: TimeoutBudget, abort: &AbortToken) -> Cancel {
  match budget.remaining_dur(Instant::now()) {
    Some(remaining) => match select(abort.aborted(), sleep(remaining)).await {
      Either::Left(()) => Cancel::Aborted,
      Either::Right(()) => Cancel::Expired,
    },
    None => {
      abort.aborted().await;
      Cancel::Aborted
    }
  }
}

/// Runs one fallible future under joint deadline and abort cancellation.
pub(crate) async fn guarded<T, F: Future<Output = Result<T>>>(
  fut: F,
  budget: TimeoutBudget,
  abort: &AbortToken,
) -> Result<T> {
  match select(fut, cancel_signal(budget, abort)).await {
    Either::Left(result) => result,
    Either::Right(cancel) => Err(cancel.into_error(budget)),
  }
}

/// Waits for one unit future under joint deadline and abort cancellation.
pub(crate) async fn guarded_wait<F: Future<Output = ()>>(
  fut: F,
  budget: TimeoutBudget,
  abort: &AbortToken,
) -> Result<()> {
  match select(fut, cancel_signal(budget, abort)).await {
    Either::Left(()) => Ok(()),
    Either::Right(cancel) => Err(cancel.into_error(budget)),
  }
}
