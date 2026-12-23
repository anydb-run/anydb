//! GC safe-point barrier held by long-running online backfills.
//!
//! A backfill reads historical rows outside one snapshot transaction, so the
//! safe-point plane must not retire history below the timestamp it started from.
//! The barrier is armed once at the backfill start timestamp and renewed on a
//! coarse cadence, then released on both the success and the failure path.

use std::time::Instant;

use anydb_cdc::SafePointRegistration;
use anydb_spi_type::{KeyspaceCodec, KeyspaceSlot};

use crate::{error::Result, gc::SafePointPlane};

/// Seconds an online backfill pins the GC safe point below its start.
pub(super) const BACKFILL_BARRIER_TTL_SEC: i64 = 600;
/// Age at which a running backfill renews its GC barrier.
pub(super) const BACKFILL_BARRIER_RENEW_SEC: u64 = 300;

/// Renewed GC barrier of one online backfill.
pub(super) struct BackfillBarrier<'a, P: SafePointPlane> {
  safe_point: &'a P,
  keyspace_id: u32,
  registration: SafePointRegistration,
  barrier_ts: u64,
  last_renew: Instant,
  armed: bool,
}

impl<'a, P: SafePointPlane> BackfillBarrier<'a, P> {
  /// Arms a fresh barrier at `barrier_ts` with a per-call nonce.
  pub(super) fn arm(
    safe_point: &'a P,
    keyspace: &KeyspaceCodec,
    barrier_ts: u64,
    nonce: u64,
  ) -> Result<Self> {
    let registration = SafePointRegistration::new(keyspace, KeyspaceSlot::Sys, 0, nonce);
    let keyspace_id = keyspace.id().get();
    let now = Instant::now();
    safe_point.set_barrier(
      keyspace_id,
      registration.service_id(),
      barrier_ts,
      BACKFILL_BARRIER_TTL_SEC,
      now,
    )?;
    Ok(Self {
      safe_point,
      keyspace_id,
      registration,
      barrier_ts,
      last_renew: now,
      armed: true,
    })
  }

  /// Renews the barrier once the renewal cadence elapsed.
  pub(super) fn renew_if_due(&mut self) -> Result<()> {
    if self.last_renew.elapsed().as_secs() < BACKFILL_BARRIER_RENEW_SEC {
      return Ok(());
    }
    let now = Instant::now();
    self.safe_point.set_barrier(
      self.keyspace_id,
      self.registration.service_id(),
      self.barrier_ts,
      BACKFILL_BARRIER_TTL_SEC,
      now,
    )?;
    self.last_renew = now;
    Ok(())
  }

  /// Removes the barrier and reports a safe-point failure.
  pub(super) fn release(mut self) -> Result<()> {
    let released = self.safe_point.delete_barrier(
      self.keyspace_id,
      self.registration.service_id(),
      Instant::now(),
    );
    // Only a barrier that is really gone disarms the drop warning.
    self.armed = released.is_err();
    released?;
    Ok(())
  }
}

impl<P: SafePointPlane> Drop for BackfillBarrier<'_, P> {
  fn drop(&mut self) {
    if self.armed {
      // A cancelled future cannot consume this Drop meaningfully, so report the
      // leak and let TTL expire it.
      log::warn!(
        "online backfill barrier {} was dropped before release",
        self.registration.service_id()
      );
    }
  }
}
