//! Keyspace GC barrier registrations shared by every engine front end.
//!
//! A registration pins one keyspace watermark for the lifetime of a long job
//! (replication slot, snapshot or backfill). The identifier is derived from the
//! keyspace, slot and node nonce by [`anydb_cdc::SafePointRegistration`], so two
//! deployments never overwrite each other's protected timestamp.

use std::{rc::Rc, time::Instant};

use anydb_base::Tso;
use anydb_cdc::SafePointRegistration as CdcSafePoint;
use anydb_ddl::{SafePointPlane, SafePointSet};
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
}
