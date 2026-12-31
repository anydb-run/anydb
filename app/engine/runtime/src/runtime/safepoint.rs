//! Keyspace GC barrier registrations shared by every engine front end.
//!
//! A registration pins one keyspace watermark for the lifetime of a long job
//! (replication slot, snapshot or backfill). The identifier is derived from the
//! keyspace, slot and node nonce by [`anydb_cdc::SafePointRegistration`], so two
//! deployments never overwrite each other's protected timestamp.

use std::rc::Rc;

use anydb_base::{TimeoutBudget, Tso};
use anydb_cdc::{Error as CdcError, SafePointRegistration as CdcSafePoint};
use anydb_ddl::GcBound;
pub use anydb_ddl::KvSafePointPlane;
use anydb_spi_kv::KvStore;
use anydb_spi_type::KeyspaceSlot;

use super::{cdc::CdcFeedSpi, cluster::CoreClusterRuntime};
use crate::error::Result;

/// Durable KV-authoritative GC barrier registration bound to one resolved slot backend.
#[derive(Clone)]
pub struct KvSafePointRegistration<B: KvStore> {
  inner: CdcSafePoint,
  plane: KvSafePointPlane<B>,
}

impl<B: KvStore> KvSafePointRegistration<B> {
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

  /// Durable KV-authoritative safe-point plane bound to this slot.
  #[inline]
  pub const fn plane(&self) -> &KvSafePointPlane<B> {
    &self.plane
  }

  /// Installs or renews this barrier in `SYS_GC_LEASE` and syncs the local floor hook.
  ///
  /// # Errors
  ///
  /// Rejects non-positive TTL, zero safe points, or barriers behind durable/local floors.
  pub async fn update(&self, safe_point: Tso, ttl_s: i64, budget: TimeoutBudget) -> Result<Tso> {
    if ttl_s <= 0 {
      return Err(CdcError::InvalidSafePointTtl.into());
    }
    if safe_point == Tso::ZERO {
      return Err(CdcError::ZeroSafePoint.into());
    }
    let installed = self
      .plane
      .set_kv_barrier(
        self.inner.keyspace_id(),
        self.inner.service_id(),
        safe_point.get(),
        ttl_s,
        budget,
      )
      .await?;
    Ok(Tso::new(installed))
  }

  /// Removes this barrier from `SYS_GC_LEASE` and returns the remaining live barrier floor.
  ///
  /// # Errors
  ///
  /// Forwards backend deletion or validation errors.
  pub async fn unregister(&self, budget: TimeoutBudget) -> Result<Option<Tso>> {
    let floor = self
      .plane
      .delete_kv_barrier(self.inner.keyspace_id(), self.inner.service_id(), budget)
      .await?;
    Ok(floor.map(Tso::new))
  }

  /// Loads the durable `(txn_safe_point, gc_safe_point)` watermark merged with local state.
  ///
  /// # Errors
  ///
  /// Forwards backend read or decode failures.
  pub async fn gc_bound(&self, budget: TimeoutBudget) -> Result<GcBound> {
    Ok(
      self
        .plane
        .kv_gc_bound(self.inner.keyspace_id(), budget)
        .await?,
    )
  }
}

impl<B: KvStore, S: CdcFeedSpi> CoreClusterRuntime<B, S> {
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

  /// Returns a KV-authoritative safe-point plane bound to the backend of `slot`.
  ///
  /// The returned handle shares the runtime's local floor-hook cache while
  /// reading and writing durable `SYS_GC_LEASE` barriers and watermarks.
  ///
  /// # Errors
  ///
  /// Returns an unresolved slot error when `slot` names a disabled engine.
  pub fn kv_safe_point(&self, slot: KeyspaceSlot) -> Result<KvSafePointPlane<B>>
  where
    B: Clone,
  {
    let (backend, _) = self.slot_store_and_codec(slot)?;
    Ok(KvSafePointPlane::with_cache(
      backend.clone(),
      Rc::clone(&self.safe_point),
    ))
  }

  /// Registers and durably persists one keyspace GC barrier bound directly to `slot`'s KV backend.
  ///
  /// # Errors
  ///
  /// Returns an unresolved slot, invalid lease, or durable floor rejection.
  pub async fn register_kv_barrier(
    &self,
    slot: KeyspaceSlot,
    (slot_id, node_nonce): (u64, u64),
    safe_point: Tso,
    ttl_sec: i64,
    budget: TimeoutBudget,
  ) -> Result<KvSafePointRegistration<B>>
  where
    B: Clone,
  {
    let (backend, keyspace) = self.slot_store_and_codec(slot)?;
    let registration = KvSafePointRegistration {
      inner: CdcSafePoint::new(keyspace, slot, slot_id, node_nonce),
      plane: KvSafePointPlane::with_cache(backend.clone(), Rc::clone(&self.safe_point)),
    };
    registration.update(safe_point, ttl_sec, budget).await?;
    Ok(registration)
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
