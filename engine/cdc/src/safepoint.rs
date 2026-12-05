//! PD 9 GC barrier registration shared by every CDC consumer.
//!
//! A barrier identifier is namespaced by keyspace, slot and compute-node
//! nonce: `anydb_ks{keyspace_id}_{slot}_node_{nonce}_slot_{slot_id}`. Two
//! keyspaces, two engines, or two stateless compute nodes subscribed to the
//! same keyspace therefore never overwrite each other's protected timestamp.

use anydb_base::{EngineKind, KeyspaceSlot, Tso};
use anydb_kv::{GcPd, KeyspaceCodec};

use crate::{Error, Result};

/// Default PD GC barrier lease in seconds.
pub const SAFE_POINT_TTL_S: i64 = 60;

/// Builds the stable barrier identifier of one engine slot.
///
/// PostgreSQL replication slots key their barrier by a 64-bit slot hash, while
/// the other engines use a 16-bit slot. Both share this helper so the PG slot
/// layer can compute the same identifier without a node nonce.
#[must_use]
pub fn service_id(keyspace_id: u32, engine: EngineKind, slot: u16) -> String {
  service_id_wide(keyspace_id, engine, u64::from(slot))
}

/// Builds the stable barrier identifier of a wide (64-bit) slot.
#[must_use]
pub fn service_id_wide(keyspace_id: u32, engine: EngineKind, slot: u64) -> String {
  format!("anydb_ks{keyspace_id}_{engine}_slot_{slot}")
}

/// One registered PD GC barrier.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SafePointRegistration {
  keyspace_id: u32,
  slot: KeyspaceSlot,
  slot_id: u64,
  node_nonce: u64,
  service_id: String,
}

impl SafePointRegistration {
  /// Builds the registration of one slot on one compute node.
  ///
  /// `node_nonce` must be unique per compute-node process; it keeps two
  /// independent subscribers of the same keyspace from sharing a barrier id.
  #[must_use]
  pub fn new(keyspace: &KeyspaceCodec, slot: KeyspaceSlot, slot_id: u64, node_nonce: u64) -> Self {
    let keyspace_id = keyspace.id().get();
    Self {
      keyspace_id,
      slot,
      slot_id,
      node_nonce,
      service_id: format!(
        "anydb_ks{keyspace_id}_{}_node_{node_nonce}_slot_{slot_id}",
        slot.suffix()
      ),
    }
  }

  /// Keyspace protected by this registration.
  #[inline]
  pub const fn keyspace_id(&self) -> u32 {
    self.keyspace_id
  }

  /// Slot whose watermark is registered.
  #[inline]
  pub const fn slot(&self) -> KeyspaceSlot {
    self.slot
  }

  /// Engine of the slot, or `None` for the `_sys` control plane.
  #[inline]
  pub const fn engine(&self) -> Option<EngineKind> {
    match self.slot {
      KeyspaceSlot::Sys => None,
      KeyspaceSlot::Engine(engine) => Some(engine),
    }
  }

  /// 64-bit slot identity (PostgreSQL replication slots are hashes).
  #[inline]
  pub const fn slot_id(&self) -> u64 {
    self.slot_id
  }

  /// Compute-node nonce that made this barrier instance unique.
  #[inline]
  pub const fn node_nonce(&self) -> u64 {
    self.node_nonce
  }

  /// PD barrier identifier.
  #[inline]
  pub fn service_id(&self) -> &str {
    &self.service_id
  }

  /// Whether this registration protects exactly `keyspace` and `slot`.
  #[must_use]
  pub fn matches(&self, keyspace: &KeyspaceCodec, slot: KeyspaceSlot) -> bool {
    self.keyspace_id == keyspace.id().get() && self.slot == slot
  }

  /// Whether `service_id` belongs to `keyspace_id`.
  ///
  /// The check strips the constant prefix and parses the decimal keyspace id
  /// without allocating a temporary string.
  #[must_use]
  pub fn is_namespaced(keyspace_id: u32, service_id: &str) -> bool {
    let Some(rest) = service_id.strip_prefix("anydb_ks") else {
      return false;
    };
    let Some((raw_id, rest)) = rest.split_once('_') else {
      return false;
    };
    !rest.is_empty() && raw_id.parse::<u32>().is_ok_and(|id| id == keyspace_id)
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
  /// PD 9 silently refuses a safe point below the keyspace transaction safe
  /// point, so the post-install state is checked and reported instead of
  /// letting the caller believe old MVCC versions are still pinned.
  ///
  /// # Errors
  ///
  /// Rejects a non-positive lease, a safe point behind the GC bound and a PD
  /// request failure.
  pub async fn arm<P: GcPd>(&self, pd: &P, safe_point: Tso, ttl_s: i64) -> Result<Tso> {
    if ttl_s <= 0 {
      return Err(Error::InvalidSafePointTtl);
    }
    pd.set_gc_barrier(self.keyspace_id, &self.service_id, safe_point.get(), ttl_s)
      .await?;
    let state = pd.get_gc_state(self.keyspace_id).await?;
    if safe_point.get() <= state.txn_safe_point {
      return Err(Error::SafePointBehindGc {
        requested: safe_point.get(),
        min_safe_point: state.txn_safe_point,
      });
    }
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
