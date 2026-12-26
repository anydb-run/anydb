//! GC safe-point barrier held by long-running online backfills.
//!
//! A backfill reads historical rows outside one snapshot transaction, so the
//! safe-point plane must not retire history below the timestamp it started from.
//! The barrier is armed once at the backfill start timestamp and renewed on a
//! coarse cadence, then released on both the success and the failure path.

use std::time::Instant;

use anydb_base::TimeoutBudget;
use anydb_cdc::SafePointRegistration;
use anydb_spi_kv::KvStore;
use anydb_spi_type::{KeyspaceCodec, KeyspaceSlot};

use crate::{
  error::Result,
  gc::{SafePointPlane, SafePointSet},
};

/// Seconds an online backfill pins the GC safe point below its start.
pub(super) const BACKFILL_BARRIER_TTL_SEC: i64 = 600;
/// Age at which a running backfill renews its GC barrier.
pub(super) const BACKFILL_BARRIER_RENEW_SEC: u64 = 300;

/// Installs one durable KV safe-point barrier and mirrors it into `safe_point`,
/// rolling back the KV barrier if the local `SafePointPlane` rejects it.
pub(super) async fn arm_kv_slot<B: KvStore, P: SafePointPlane>(
  kv_mirror: &SafePointSet,
  backend: &B,
  safe_point: &P,
  (keyspace_id, barrier_id): (u32, &str),
  (barrier_ts, ttl_s): (u64, i64),
  budget: TimeoutBudget,
) -> Result<()> {
  kv_mirror
    .set_kv_barrier(
      backend,
      (keyspace_id, barrier_id),
      barrier_ts,
      ttl_s,
      budget,
    )
    .await?;
  if let Err(err) =
    safe_point.set_barrier(keyspace_id, barrier_id, barrier_ts, ttl_s, Instant::now())
  {
    if let Err(release_err) = kv_mirror
      .delete_kv_barrier(backend, keyspace_id, barrier_id, TimeoutBudget::empty())
      .await
    {
      log::warn!(
        "failed to clean up KV barrier {barrier_id} after local arm failure: {release_err}"
      );
    }
    return Err(err);
  }
  Ok(())
}

/// Removes one durable KV safe-point barrier and its local mirror using an
/// unbounded budget so cancelled or timed-out callers cannot leak KV barriers.
pub(super) async fn release_kv_slot<B: KvStore, P: SafePointPlane>(
  kv_mirror: &SafePointSet,
  backend: &B,
  safe_point: &P,
  keyspace_id: u32,
  barrier_id: &str,
) -> (Result<()>, Result<()>) {
  let kv_res = kv_mirror
    .delete_kv_barrier(backend, keyspace_id, barrier_id, TimeoutBudget::empty())
    .await
    .map(|_| ());
  let local_res = safe_point
    .delete_barrier(keyspace_id, barrier_id, Instant::now())
    .map(|_| ());
  (kv_res, local_res)
}

/// Renewed GC barrier of one online backfill persisted into KV (`SYS_GC_LEASE`)
/// alongside local [`SafePointPlane`] notifications.
pub(super) struct KvBackfillBarrier<'a, B: KvStore, P: SafePointPlane> {
  backend: &'a B,
  kv_mirror: SafePointSet,
  safe_point: &'a P,
  keyspace_id: u32,
  registration: SafePointRegistration,
  barrier_ts: u64,
  last_renew: Instant,
  kv_armed: bool,
  local_armed: bool,
}

impl<'a, B: KvStore, P: SafePointPlane> KvBackfillBarrier<'a, B, P> {
  /// Arms a fresh durable KV barrier at `barrier_ts` with a per-call nonce.
  pub(super) async fn arm(
    backend: &'a B,
    safe_point: &'a P,
    keyspace: &KeyspaceCodec,
    (barrier_ts, nonce): (u64, u64),
    budget: TimeoutBudget,
  ) -> Result<Self> {
    let registration = SafePointRegistration::new(keyspace, KeyspaceSlot::Sys, 0, nonce);
    let keyspace_id = keyspace.id().get();
    let kv_mirror = SafePointSet::new();
    arm_kv_slot(
      &kv_mirror,
      backend,
      safe_point,
      (keyspace_id, registration.service_id()),
      (barrier_ts, BACKFILL_BARRIER_TTL_SEC),
      budget,
    )
    .await?;
    Ok(Self {
      backend,
      kv_mirror,
      safe_point,
      keyspace_id,
      registration,
      barrier_ts,
      last_renew: Instant::now(),
      kv_armed: true,
      local_armed: true,
    })
  }

  /// Renews the durable KV barrier and local state once the renewal cadence elapsed.
  pub(super) async fn renew_if_due(&mut self, budget: TimeoutBudget) -> Result<()> {
    if self.last_renew.elapsed().as_secs() < BACKFILL_BARRIER_RENEW_SEC {
      return Ok(());
    }
    arm_kv_slot(
      &self.kv_mirror,
      self.backend,
      self.safe_point,
      (self.keyspace_id, self.registration.service_id()),
      (self.barrier_ts, BACKFILL_BARRIER_TTL_SEC),
      budget,
    )
    .await?;
    self.last_renew = Instant::now();
    Ok(())
  }

  /// Removes the KV and local barrier and reports the first safe-point failure.
  pub(super) async fn release(mut self) -> Result<()> {
    let (kv_res, local_res) = release_kv_slot(
      &self.kv_mirror,
      self.backend,
      self.safe_point,
      self.keyspace_id,
      self.registration.service_id(),
    )
    .await;
    self.kv_armed = kv_res.is_err();
    self.local_armed = local_res.is_err();
    kv_res?;
    local_res
  }
}

impl<B: KvStore, P: SafePointPlane> Drop for KvBackfillBarrier<'_, B, P> {
  fn drop(&mut self) {
    if self.kv_armed || self.local_armed {
      // A cancelled future cannot perform async cleanup inside synchronous Drop,
      // so warn explicitly and let the bounded KV barrier TTL expire it.
      log::warn!(
        "online KV backfill barrier {} was dropped before release (kv_armed={}, local_armed={})",
        self.registration.service_id(),
        self.kv_armed,
        self.local_armed
      );
    }
  }
}
