//! Wall-clock settleable hour calculation with post-hour grace window.
//!
//! Stateless compute nodes persist node-exclusive cumulative rows on a
//! minute-level cycle. An hour is settleable once the PD TSO physical clock
//! passes the end of that UTC hour plus [`SETTLE_GRACE_MS`].

use anydb_base::{EngineKind, TimeoutBudget, tso_physical_ms};
use anydb_kv::KvClient;
use hio_sync::AbortToken;

use crate::{
  Error, HOUR_MS, Result, TiKvUsageStore, UsageTarget,
  cancel::{cold_fut, race},
  tikv::Snapshot,
};

/// Default post-hour grace window (10 minutes) before an hour settles.
///
/// Comfortably spans a 1-5 minute flush cadence plus transient retries.
pub const SETTLE_GRACE_MS: u64 = 10 * 60_000;

/// Exclusive UTC hour safe for billing settlement given a PD physical clock
/// timestamp and post-hour grace window.
#[inline]
#[must_use]
pub const fn settleable_hour_from_ms(physical_now_ms: u64, grace_ms: u64) -> u64 {
  physical_now_ms.saturating_sub(grace_ms) / HOUR_MS
}

impl<B: KvClient + Clone + 'static> TiKvUsageStore<B> {
  /// Exclusive hour safe for automatic publication based on PD TSO wall clock
  /// and [`SETTLE_GRACE_MS`].
  ///
  /// # Errors
  /// Returns missing backend, timeout, cancellation or backend failures.
  pub async fn publishable_hour(
    &self,
    _engine: EngineKind,
    budget: TimeoutBudget,
    abort: &AbortToken,
  ) -> Result<Option<u64>> {
    let now_ms = self.physical_now_ms(budget, abort).await?;
    Ok(Some(settleable_hour_from_ms(now_ms, SETTLE_GRACE_MS)))
  }

  /// Current PD TSO physical millisecond for billing hour boundaries.
  ///
  /// # Errors
  /// Returns a missing backend, timeout, cancellation or backend failure.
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

impl<B: KvClient> Snapshot<'_, B> {
  /// Trusted exclusive hour derived from this snapshot's TSO and grace window.
  #[inline]
  pub(crate) fn confirmed_hour(&self) -> u64 {
    settleable_hour_from_ms(tso_physical_ms(self.ts), SETTLE_GRACE_MS)
  }
}
