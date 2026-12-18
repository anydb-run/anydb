//! PD GC barrier registrations shared by every engine front end.
//!
//! A registration pins one keyspace watermark for the lifetime of a long job
//! (replication slot, snapshot or backfill). The identifier is derived from the
//! keyspace, slot and node nonce by [`anydb_cdc::SafePointRegistration`], so two
//! deployments of the same cluster never overwrite each other's protected
//! timestamp.

use std::rc::Rc;

use anydb_base::{KeyspaceSlot, Tso};
use anydb_cdc::SafePointRegistration as CdcSafePoint;
use anydb_kv::{GcPd, KvClient, PdClient};

use super::{cdc::CdcFeedSpi, cluster::CoreClusterRuntime};
use crate::error::{Error, Result};

/// Installs or renews one keyspace-namespaced PD GC barrier.
///
/// # Errors
///
/// Forwards the PD request failure.
pub async fn set_gc_barrier<G: GcPd>(
  pd: &G,
  keyspace_id: u32,
  service_id: &str,
  safe_point: u64,
  ttl_s: i64,
) -> Result<()> {
  pd.set_gc_barrier(keyspace_id, service_id, safe_point, ttl_s)
    .await
    .map_err(Error::from)?;
  Ok(())
}

/// Removes one keyspace-namespaced PD GC barrier.
///
/// # Errors
///
/// Forwards the PD request failure.
pub async fn delete_gc_barrier<G: GcPd>(pd: &G, keyspace_id: u32, service_id: &str) -> Result<()> {
  pd.delete_gc_barrier(keyspace_id, service_id)
    .await
    .map_err(Error::from)
}

/// Registered PD GC barrier with its static control-plane source.
pub struct SafePointRegistration<G: GcPd = PdClient> {
  inner: CdcSafePoint,
  gc: Rc<G>,
}

impl<G: GcPd> Clone for SafePointRegistration<G> {
  fn clone(&self) -> Self {
    Self {
      inner: self.inner.clone(),
      gc: Rc::clone(&self.gc),
    }
  }
}

impl<G: GcPd> SafePointRegistration<G> {
  /// PD barrier identifier.
  #[inline]
  pub fn service_id(&self) -> &str {
    self.inner.service_id()
  }

  /// Keyspace protected by this registration.
  #[inline]
  pub const fn keyspace_id(&self) -> u32 {
    self.inner.keyspace_id()
  }

  /// Installs or renews the barrier at `safe_point` for `ttl_s` seconds.
  ///
  /// # Errors
  ///
  /// Rejects a non-positive TTL, a zero safe point or the PD request failure.
  pub async fn update(&self, safe_point: Tso, ttl_s: i64) -> Result<Tso> {
    self
      .inner
      .arm(&*self.gc, safe_point, ttl_s)
      .await
      .map_err(Error::from)
  }

  /// Removes the registration and returns the remaining barrier floor.
  ///
  /// # Errors
  ///
  /// Returns the PD delete or state read failure.
  pub async fn unregister(&self) -> Result<Tso> {
    self.inner.release(&*self.gc).await.map_err(Error::from)
  }
}

impl<B: KvClient, G: GcPd, S: CdcFeedSpi> CoreClusterRuntime<B, G, S> {
  /// Registers one PD GC barrier and returns its renewable handle.
  ///
  /// The barrier identifier is derived from the resolved keyspace, the slot and
  /// the caller's node nonce, so it names a keyspace this runtime owns by
  /// construction and never depends on an ad-hoc string.
  ///
  /// # Errors
  ///
  /// Returns an unresolved slot, an invalid lease or the PD request failure.
  pub async fn register_safe_point(
    &self,
    slot: KeyspaceSlot,
    slot_id: u64,
    node_nonce: u64,
    safe_point: Tso,
    ttl_sec: i64,
  ) -> Result<SafePointRegistration<G>> {
    let keyspace = self
      .keyspace
      .codec(slot)
      .ok_or_else(|| Error::config("safe-point slot names no owned keyspace"))?;
    let registration = SafePointRegistration {
      inner: CdcSafePoint::new(keyspace, slot, slot_id, node_nonce),
      gc: Rc::clone(&self.gc),
    };
    registration.update(safe_point, ttl_sec).await?;
    Ok(registration)
  }
}
