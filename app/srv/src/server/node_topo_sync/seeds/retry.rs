//! Bounded retry helper shared by seed mutation clients.

use core::{future::Future, time::Duration};
use std::time::Instant;

use anydb_net::Shutdown;
use hio_ctrl::{BackoffState, ExpBackoff};
use hio_exec::{Deadline, Either, select, sleep, timeout_at};

use crate::error::{Error, Result};

const SEED_RETRY_INIT: Duration = Duration::from_millis(200);
const SEED_RETRY_MAX: Duration = Duration::from_secs(1);

pub(in crate::server::node_topo_sync) struct SeedRetry {
  dl_at: Instant,
  dl: Deadline,
  backoff: BackoffState,
  budget: Duration,
  last_err: Option<Error>,
}

impl SeedRetry {
  pub(in crate::server::node_topo_sync) fn new(budget: Duration) -> Self {
    let dl_at = Instant::now() + budget;
    Self {
      dl_at,
      dl: Deadline::Instant(dl_at),
      backoff: ExpBackoff::from_duration(SEED_RETRY_INIT, SEED_RETRY_MAX).state(),
      budget,
      last_err: None,
    }
  }

  /// Returns the remaining retry budget before the retry deadline elapses.
  pub(in crate::server::node_topo_sync) fn remaining(&self) -> Duration {
    self.dl_at.saturating_duration_since(Instant::now())
  }

  pub(in crate::server::node_topo_sync) async fn step<T>(
    &mut self,
    label: &str,
    stop: &Shutdown,
    fut: impl Future<Output = Result<T>>,
  ) -> Result<Option<T>> {
    if stop.hit() {
      return Err(self.last_err.take().unwrap_or(Error::Stopped));
    }
    match select(stop.wait(), timeout_at(self.dl, fut)).await {
      Either::Left(()) => Err(self.last_err.take().unwrap_or(Error::Stopped)),
      Either::Right(Err(_)) => Err(self.last_err.take().unwrap_or_else(|| {
        Error::Server(format!(
          "{label} timed out after {}ms",
          self.budget.as_millis()
        ))
      })),
      Either::Right(Ok(Ok(val))) => Ok(Some(val)),
      Either::Right(Ok(Err(err))) if matches!(err, Error::Invalid(_)) => Err(err),
      Either::Right(Ok(Err(err))) => {
        self.last_err = Some(err);
        let rem = self.dl_at.saturating_duration_since(Instant::now());
        if rem.is_zero() {
          return Err(
            self
              .last_err
              .take()
              .unwrap_or_else(|| Error::Server(format!("{label} timed out"))),
          );
        }
        let step = self.backoff.next_equal_jitter().min(rem);
        if matches!(select(stop.wait(), sleep(step)).await, Either::Left(())) {
          return Err(self.last_err.take().unwrap_or(Error::Stopped));
        }
        Ok(None)
      }
    }
  }
}
