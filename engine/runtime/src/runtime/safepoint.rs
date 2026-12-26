//! Keyspace GC barrier registrations shared by every engine front end.
//!
//! A registration pins one keyspace watermark for the lifetime of a long job
//! (replication slot, snapshot or backfill). The identifier is derived from the
//! keyspace, slot and node nonce by [`anydb_cdc::SafePointRegistration`], so two
//! deployments never overwrite each other's protected timestamp.

use std::{rc::Rc, time::Instant};

use anydb_base::{TimeoutBudget, Tso};
use anydb_cdc::SafePointRegistration as CdcSafePoint;
use anydb_ddl::{GcBound, SafePointPlane, SafePointSet};
use anydb_spi_kv::KvStore;
use anydb_spi_type::KeyspaceSlot;

use super::{cdc::CdcFeedSpi, cluster::CoreClusterRuntime};
use crate::error::{Error, Result};

/// Installs or renews one keyspace-namespaced GC barrier.
///
/// # Errors
///
/// Forwards safe-point validation or floor rejections.
pub fn set_gc_barrier<P: SafePointPlane>(
  plane: &P,
  keyspace_id: u32,
  service_id: &str,
  safe_point: Tso,
  ttl_s: i64,
) -> Result<Tso> {
  let installed = plane.set_barrier(
    keyspace_id,
    service_id,
    safe_point.get(),
    ttl_s,
    Instant::now(),
  )?;
  Ok(Tso::new(installed))
}

/// Removes one keyspace-namespaced GC barrier and returns the remaining floor.
///
/// # Errors
///
/// Forwards service-id validation failures.
pub fn delete_gc_barrier<P: SafePointPlane>(
  plane: &P,
  keyspace_id: u32,
  service_id: &str,
) -> Result<Option<Tso>> {
  let floor = plane.delete_barrier(keyspace_id, service_id, Instant::now())?;
  Ok(floor.map(Tso::new))
}

/// Registered GC barrier handle bound to the runtime safe-point plane.
#[derive(Clone)]
pub struct SafePointRegistration {
  inner: CdcSafePoint,
  safe_point: Rc<SafePointSet>,
}

impl SafePointRegistration {
  /// Namespaced barrier identifier.
  #[inline]
  pub fn service_id(&self) -> &str {
    self.inner.service_id()
  }

  /// Keyspace protected by this registration.
  #[inline]
  pub const fn keyspace_id(&self) -> u32 {
    self.inner.keyspace_id()
  }

  /// Slot protected by this registration.
  #[inline]
  pub const fn slot(&self) -> KeyspaceSlot {
    self.inner.slot()
  }

  /// Installs or renews the barrier at `safe_point` for `ttl_s` seconds.
  ///
  /// # Errors
  ///
  /// Rejects a non-positive TTL, a zero safe point, or a barrier behind the floor.
  pub fn update(&self, safe_point: Tso, ttl_s: i64) -> Result<Tso> {
    if ttl_s <= 0 {
      return Err(anydb_cdc::Error::InvalidSafePointTtl.into());
    }
    if safe_point == Tso::ZERO {
      return Err(anydb_cdc::Error::ZeroSafePoint.into());
    }
    let installed = self.safe_point.set_barrier(
      self.inner.keyspace_id(),
      self.inner.service_id(),
      safe_point.get(),
      ttl_s,
      Instant::now(),
    )?;
    Ok(Tso::new(installed))
  }

  /// Removes the registration and returns the remaining barrier floor.
  ///
  /// # Errors
  ///
  /// Forwards barrier removal errors.
  pub fn unregister(&self) -> Result<Tso> {
    let floor = self.safe_point.delete_barrier(
      self.inner.keyspace_id(),
      self.inner.service_id(),
      Instant::now(),
    )?;
    Ok(floor.map_or(Tso::ZERO, Tso::new))
  }

  /// Persists or renews this barrier in durable KV storage (`SYS_GC_LEASE`) and local state.
  ///
  /// # Errors
  ///
  /// Rejects non-positive TTL, zero safe points, or barriers behind local or durable floors.
  pub async fn update_kv<B: KvStore>(
    &self,
    backend: &B,
    safe_point: Tso,
    ttl_s: i64,
    budget: TimeoutBudget,
  ) -> Result<Tso> {
    let installed = self
      .safe_point
      .set_kv_barrier(
        backend,
        (self.inner.keyspace_id(), self.inner.service_id()),
        safe_point.get(),
        ttl_s,
        budget,
      )
      .await?;
    Ok(Tso::new(installed))
  }

  /// Removes this barrier from durable KV storage (`SYS_GC_LEASE`) and returns the merged floor.
  ///
  /// # Errors
  ///
  /// Forwards KV deletion or validation errors.
  pub async fn unregister_kv<B: KvStore>(&self, backend: &B, budget: TimeoutBudget) -> Result<Tso> {
    let floor = self
      .safe_point
      .delete_kv_barrier(
        backend,
        self.inner.keyspace_id(),
        self.inner.service_id(),
        budget,
      )
      .await?;
    Ok(floor.map_or(Tso::ZERO, Tso::new))
  }
}

impl<B: KvStore, S: CdcFeedSpi> CoreClusterRuntime<B, S> {
  /// Registers one keyspace GC barrier and returns its renewable handle.
  ///
  /// The barrier identifier is derived from the resolved keyspace, the slot and
  /// the caller's node nonce, so it names a keyspace this runtime owns by
  /// construction and never depends on an ad-hoc string.
  ///
  /// # Errors
  ///
  /// Returns an unresolved slot, an invalid lease, or a floor rejection.
  pub fn register_safe_point(
    &self,
    slot: KeyspaceSlot,
    slot_id: u64,
    node_nonce: u64,
    safe_point: Tso,
    ttl_sec: i64,
  ) -> Result<SafePointRegistration> {
    let keyspace = self
      .keyspace
      .codec(slot)
      .ok_or_else(|| Error::config("safe-point slot names no owned keyspace"))?;
    let registration = SafePointRegistration {
      inner: CdcSafePoint::new(keyspace, slot, slot_id, node_nonce),
      safe_point: Rc::clone(&self.safe_point),
    };
    registration.update(safe_point, ttl_sec)?;
    Ok(registration)
  }

  /// Registers and durably persists one keyspace GC barrier in `SYS_GC_LEASE`.
  ///
  /// # Errors
  ///
  /// Returns an unresolved slot, invalid lease, or durable floor rejection.
  pub async fn register_kv_safe_point(
    &self,
    slot: KeyspaceSlot,
    (slot_id, node_nonce): (u64, u64),
    safe_point: Tso,
    ttl_sec: i64,
    budget: TimeoutBudget,
  ) -> Result<SafePointRegistration> {
    let (backend, keyspace) = self.slot_store_and_codec(slot)?;
    let registration = SafePointRegistration {
      inner: CdcSafePoint::new(keyspace, slot, slot_id, node_nonce),
      safe_point: Rc::clone(&self.safe_point),
    };
    registration
      .update_kv(backend, safe_point, ttl_sec, budget)
      .await?;
    Ok(registration)
  }

  /// Persists or renews an explicit keyspace-namespaced GC barrier in `SYS_GC_LEASE`.
  ///
  /// # Errors
  ///
  /// Returns an unresolved slot, validation failure, or durable floor rejection.
  pub async fn set_kv_barrier(
    &self,
    slot: KeyspaceSlot,
    service_id: &str,
    safe_point: Tso,
    ttl_sec: i64,
    budget: TimeoutBudget,
  ) -> Result<Tso> {
    let (backend, keyspace) = self.slot_store_and_codec(slot)?;
    let installed = self
      .safe_point
      .set_kv_barrier(
        backend,
        (keyspace.id().get(), service_id),
        safe_point.get(),
        ttl_sec,
        budget,
      )
      .await?;
    Ok(Tso::new(installed))
  }

  /// Removes an explicit GC barrier from `SYS_GC_LEASE` and returns the remaining floor.
  ///
  /// # Errors
  ///
  /// Returns an unresolved slot, validation failure, or backend deletion error.
  pub async fn delete_kv_barrier(
    &self,
    slot: KeyspaceSlot,
    service_id: &str,
    budget: TimeoutBudget,
  ) -> Result<Option<Tso>> {
    let (backend, keyspace) = self.slot_store_and_codec(slot)?;
    let floor = self
      .safe_point
      .delete_kv_barrier(backend, keyspace.id().get(), service_id, budget)
      .await?;
    Ok(floor.map(Tso::new))
  }

  /// Loads the durable `(txn_safe_point, gc_safe_point)` watermark merged with local state.
  ///
  /// # Errors
  ///
  /// Returns an unresolved slot or backend read/decode error.
  pub async fn kv_gc_bound(&self, slot: KeyspaceSlot, budget: TimeoutBudget) -> Result<GcBound> {
    let (backend, keyspace) = self.slot_store_and_codec(slot)?;
    Ok(
      self
        .safe_point
        .kv_gc_bound(backend, keyspace.id().get(), budget)
        .await?,
    )
  }
}
