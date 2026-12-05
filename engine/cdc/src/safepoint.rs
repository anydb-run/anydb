//! PD 9 GC barrier registration shared by every CDC consumer.
//!
//! A barrier identifier is namespaced by keyspace and engine:
//! `anydb_ks{keyspace_id}_{engine}_slot_{slot}`. Two keyspaces of one PD
//! cluster, or two engines of one keyspace, can therefore never overwrite each
//! other's protected timestamp. An inbound replica and an outbound publisher use
//! different slots, so each watermark pins only the history it still needs.

use anydb_base::{EngineKind, Tso};
use anydb_kv::{GcPd, KeyspaceCodec};

use crate::{Error, Result};

/// Default PD GC barrier lease in seconds.
pub const SAFE_POINT_TTL_S: i64 = 60;

/// Builds the standard CDC barrier identifier of one keyspace slot.
#[must_use]
pub fn service_id(keyspace_id: u32, engine: EngineKind, slot: u16) -> String {
  service_id_wide(keyspace_id, engine, u64::from(slot))
}

/// Builds the standard CDC barrier identifier of a wide (64-bit) slot key.
///
/// PostgreSQL slot identities are 64-bit hashes, so they cannot share the
/// 16-bit slot field the other engines use without risking a collision.
#[must_use]
pub fn service_id_wide(keyspace_id: u32, engine: EngineKind, slot: u64) -> String {
  format!("anydb_ks{keyspace_id}_{engine}_slot_{slot}")
}

/// One registered PD GC barrier.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SafePointRegistration {
  keyspace_id: u32,
  engine: EngineKind,
  slot: u16,
  service_id: String,
}

impl SafePointRegistration {
  /// Builds the registration of `engine` slot `slot` inside `keyspace`.
  #[must_use]
  pub fn new(keyspace: &KeyspaceCodec, engine: EngineKind, slot: u16) -> Self {
    Self {
      keyspace_id: keyspace.id().get(),
      engine,
      slot,
      service_id: service_id(keyspace.id().get(), engine, slot),
    }
  }

  /// Keyspace protected by this registration.
  #[inline]
  pub const fn keyspace_id(&self) -> u32 {
    self.keyspace_id
  }

  /// Engine owning the protected keyspace.
  #[inline]
  pub const fn engine(&self) -> EngineKind {
    self.engine
  }

  /// Slot whose watermark is registered.
  #[inline]
  pub const fn slot(&self) -> u16 {
    self.slot
  }

  /// PD barrier identifier.
  #[inline]
  pub fn service_id(&self) -> &str {
    &self.service_id
  }

  /// Whether `service_id` belongs to `keyspace_id`.
  #[must_use]
  pub fn is_namespaced(keyspace_id: u32, service_id: &str) -> bool {
    let prefix = format!("anydb_ks{keyspace_id}_");
    service_id.starts_with(prefix.as_str())
  }

  /// Validates that the stored identifier carries this keyspace namespace.
  ///
  /// # Errors
  ///
  /// Returns [`Error::InvalidServiceId`] when the namespace is missing.
  pub fn validate(&self) -> Result<()> {
    if Self::is_namespaced(self.keyspace_id, &self.service_id) {
      Ok(())
    } else {
      Err(Error::InvalidServiceId)
    }
  }

  /// Installs or renews the GC barrier at `safe_point`.
  ///
  /// Returns the minimum barrier timestamp currently installed on the keyspace.
  ///
  /// # Errors
  ///
  /// Rejects a non-positive lease and forwards the PD request failure.
  pub async fn arm<P: GcPd>(&self, pd: &P, safe_point: Tso, ttl_s: i64) -> Result<Tso> {
    self.validate()?;
    if ttl_s <= 0 {
      return Err(Error::InvalidSafePointTtl);
    }
    pd.set_gc_barrier(self.keyspace_id, &self.service_id, safe_point.get(), ttl_s)
      .await?;
    let state = pd.get_gc_state(self.keyspace_id).await?;
    Ok(Tso::new(state.barrier_floor()))
  }

  /// Renews the barrier with the default lease.
  ///
  /// # Errors
  ///
  /// Forwards the PD request failure.
  pub async fn arm_default<P: GcPd>(&self, pd: &P, safe_point: Tso) -> Result<Tso> {
    self.arm(pd, safe_point, SAFE_POINT_TTL_S).await
  }

  /// Removes the registration.
  ///
  /// Returns the minimum barrier timestamp left on the keyspace.
  ///
  /// # Errors
  ///
  /// Forwards the PD request failure.
  pub async fn release<P: GcPd>(&self, pd: &P) -> Result<Tso> {
    pd.delete_gc_barrier(self.keyspace_id, &self.service_id)
      .await?;
    let state = pd.get_gc_state(self.keyspace_id).await?;
    Ok(Tso::new(state.barrier_floor()))
  }
}
