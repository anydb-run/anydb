//! Wall-clock settleable hour calculation with post-hour grace window.

use anydb_base::{TimeoutBudget, tso_physical_ms};
use anydb_kv::KvClient;
use hio_sync::AbortToken;

use crate::{
  Error, HOUR_MS, Result, TiKvUsageStore, UsageTarget,
  cancel::{cold_fut, race},
};

/// Default post-hour grace window (10 minutes) before an hour settles.
pub const SETTLE_GRACE_MS: u64 = 10 * 60_000;

/// Exclusive UTC hour safe for billing settlement given a physical clock and grace.
#[inline]
#[must_use]
pub const fn settleable_hour_from_ms(physical_now_ms: u64, grace_ms: u64) -> u64 {
  physical_now_ms.saturating_sub(grace_ms) / HOUR_MS
}

impl<B: KvClient + Clone + 'static> TiKvUsageStore<B> {
  /// Exclusive hour safe for automatic publication based on PD TSO wall clock.
  ///
  /// # Errors
  /// Returns timeout, cancellation or backend failures.
  pub async fn publishable_hour(
    &self,
    budget: TimeoutBudget,
    abort: &AbortToken,
  ) -> Result<Option<u64>> {
    let now_ms = self.physical_now_ms(budget, abort).await?;
    Ok(Some(settleable_hour_from_ms(now_ms, SETTLE_GRACE_MS)))
  }

  /// Current PD TSO physical millisecond for billing hour boundaries.
  ///
  /// # Errors
  /// Returns missing backend, timeout, cancellation or backend failures.
  pub(crate) async fn physical_now_ms(
    &self,
    budget: TimeoutBudget,
    abort: &AbortToken,
  ) -> Result<u64> {
    let backend = self.client(UsageTarget::Sys)?;
    let ts = cold_fut(|| {
      race(budget, abort, async {
        let ts = backend.tso().await?;
        Ok::<u64, Error>(ts)
      })
    })
    .await??;
    Ok(tso_physical_ms(ts))
  }
}
