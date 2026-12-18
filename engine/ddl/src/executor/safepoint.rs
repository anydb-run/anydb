//! GC safe-point barrier held by long-running online backfills.
//!
//! A backfill reads historical rows outside one snapshot transaction, so PD
//! must not retire history below the timestamp it started from. The barrier is
//! armed once at the backfill start timestamp and renewed on a coarse cadence,
//! then released on both the success and the failure path.

use anydb_base::{KeyspaceSlot, Tso};
use anydb_cdc::{SafePointLease, SafePointRegistration};
use anydb_kv::{GcBarrier, GcPd, GcState, KeyspaceCodec, KvError, KvResult, TxnSafePointAdvance};

use crate::error::Result;

/// Seconds an online backfill pins the GC safe point below its start.
pub(super) const BACKFILL_BARRIER_TTL_SEC: i64 = 600;
/// Age at which a running backfill renews its GC barrier.
pub(super) const BACKFILL_BARRIER_RENEW_SEC: u64 = 300;

/// Zero-sized GC control plane used by entry points that have no PD handle.
///
/// Every method is unreachable because a barrier is only armed when a real
/// handle is present, but the type lets the generic backfill body stay single
/// while an older entry point passes no barrier.
pub(super) struct NoPd;

impl GcPd for NoPd {
  async fn get_gc_state(&self, _keyspace_id: u32) -> KvResult<GcState> {
    Err(no_control_plane())
  }

  async fn advance_txn_safe_point(
    &self,
    _keyspace_id: u32,
    _target: u64,
  ) -> KvResult<TxnSafePointAdvance> {
    Err(no_control_plane())
  }

  async fn set_gc_barrier(
    &self,
    _keyspace_id: u32,
    _barrier_id: &str,
    _barrier_ts: u64,
    _ttl_second: i64,
  ) -> KvResult<GcBarrier> {
    Err(no_control_plane())
  }

  async fn delete_gc_barrier(&self, _keyspace_id: u32, _barrier_id: &str) -> KvResult<()> {
    Err(no_control_plane())
  }
}

/// Error returned when a missing GC control plane is reached.
fn no_control_plane() -> KvError {
  KvError::RegionError("online backfill has no GC control plane")
}

/// Renewed GC barrier of one online backfill.
pub(super) struct BackfillBarrier<'a, P: GcPd> {
  pd: &'a P,
  lease: SafePointLease<'a, P>,
  registration: SafePointRegistration,
  armed: bool,
}

impl<'a, P: GcPd> BackfillBarrier<'a, P> {
  /// Arms a fresh barrier at `safe_point` with a per-call nonce.
  pub(super) async fn arm(
    pd: &'a P,
    keyspace: &KeyspaceCodec,
    safe_point: u64,
    nonce: u64,
  ) -> Result<Self> {
    let registration = SafePointRegistration::new(keyspace, KeyspaceSlot::Sys, 0, nonce);
    registration
      .arm(pd, Tso::new(safe_point), BACKFILL_BARRIER_TTL_SEC)
      .await?;
    let lease = SafePointLease::new(
      registration.clone(),
      pd,
      Tso::new(safe_point),
      BACKFILL_BARRIER_TTL_SEC,
      BACKFILL_BARRIER_RENEW_SEC,
    );
    Ok(Self {
      pd,
      lease,
      registration,
      armed: true,
    })
  }

  /// Renews the barrier once the renewal cadence elapsed.
  pub(super) async fn renew_if_due(&mut self) -> Result<()> {
    self.lease.renew_if_due().await?;
    Ok(())
  }

  /// Removes the barrier and reports a PD failure.
  pub(super) async fn release(mut self) -> Result<()> {
    let released = self.registration.release(self.pd).await;
    // Only a barrier that is really gone disarms the drop warning.
    self.armed = released.is_err();
    released?;
    Ok(())
  }
}

impl<P: GcPd> Drop for BackfillBarrier<'_, P> {
  fn drop(&mut self) {
    if self.armed {
      // A cancelled future cannot await the release, so the barrier stays
      // until its TTL expires. Report it instead of dropping the evidence.
      log::warn!(
        "online backfill barrier {} was dropped before release",
        self.registration.service_id()
      );
    }
  }
}
