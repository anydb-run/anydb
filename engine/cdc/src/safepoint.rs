//! PD 9 GC barrier registration shared by every CDC consumer.
//!
//! A barrier identifier is namespaced by keyspace, slot and compute-node
//! nonce: `anydb_ks{keyspace_id}_{slot}_node_{nonce}_slot_{slot_id}`. Two
//! keyspaces, two engines, or two stateless compute nodes subscribed to the
//! same keyspace therefore never overwrite each other's protected timestamp.

use std::time::Instant;

use anydb_base::{EngineKind, KeyspaceSlot, Tso};
use anydb_kv::{GcPd, KeyspaceCodec};

use crate::{Error, Result};

/// Default PD GC barrier lease in seconds.
pub const SAFE_POINT_TTL_S: i64 = 60;

/// Builds one keyspace-namespaced PD barrier identifier.
fn barrier_id(keyspace_id: u32, label: &str, slot: u64, node_nonce: Option<u64>) -> String {
  match node_nonce {
    Some(nonce) => format!("anydb_ks{keyspace_id}_{label}_node_{nonce}_slot_{slot}"),
    None => format!("anydb_ks{keyspace_id}_{label}_slot_{slot}"),
  }
}

/// Builds the stable barrier identifier of a wide (64-bit) slot.
#[must_use]
pub fn service_id_wide(keyspace_id: u32, engine: EngineKind, slot: u64) -> String {
  barrier_id(keyspace_id, engine.as_str(), slot, None)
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
      service_id: barrier_id(keyspace_id, slot.suffix(), slot_id, Some(node_nonce)),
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

  /// Installs or renews the GC barrier at `safe_point` with one PD call.
  ///
  /// PD 9 checks the transaction safe point atomically inside
  /// `set_gc_barrier`, so a safe point behind the GC bound is rejected by the
  /// same request that would otherwise install the barrier. No read-then-write
  /// window and no compensating delete remain.
  ///
  /// Returns the timestamp of the barrier this registration installed.
  ///
  /// # Errors
  ///
  /// Rejects a non-positive lease, a zero safe point, a foreign service id and
  /// forwards a PD rejection or request failure.
  pub async fn arm<P: GcPd>(&self, pd: &P, safe_point: Tso, ttl_s: i64) -> Result<Tso> {
    if ttl_s <= 0 {
      return Err(Error::InvalidSafePointTtl);
    }
    if safe_point == Tso::ZERO {
      return Err(Error::ZeroSafePoint);
    }
    if !Self::is_namespaced(self.keyspace_id, &self.service_id) {
      return Err(Error::InvalidServiceId);
    }
    let barrier = pd
      .set_gc_barrier(self.keyspace_id, &self.service_id, safe_point.get(), ttl_s)
      .await?;
    Ok(Tso::new(barrier.barrier_ts))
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

/// Throttled lease over one registered GC barrier.
///
/// Consumers that hold a barrier for a long-running job (flashback, backfill)
/// renew it only after `renew_after_s` elapse, so the PD call stays off the
/// per-page hot path. The lease owns the registration and the PD handle; the
/// barrier itself remains the single [`SafePointRegistration`] seam.
pub struct SafePointLease<'a, P: GcPd> {
  pd: &'a P,
  registration: SafePointRegistration,
  safe_point: Tso,
  ttl_s: i64,
  renew_after_s: u64,
  last_renew: Instant,
}

impl<'a, P: GcPd> SafePointLease<'a, P> {
  /// Wraps one armed registration.
  #[must_use]
  pub fn new(
    registration: SafePointRegistration,
    pd: &'a P,
    safe_point: Tso,
    ttl_s: i64,
    renew_after_s: u64,
  ) -> Self {
    Self {
      pd,
      registration,
      safe_point,
      ttl_s,
      renew_after_s,
      last_renew: Instant::now(),
    }
  }

  /// Borrows the wrapped registration.
  #[inline]
  pub fn registration(&self) -> &SafePointRegistration {
    &self.registration
  }

  /// Renews the barrier once `renew_after_s` have elapsed.
  ///
  /// # Errors
  ///
  /// Forwards the PD barrier failure.
  pub async fn renew_if_due(&mut self) -> Result<()> {
    if self.last_renew.elapsed().as_secs() < self.renew_after_s {
      return Ok(());
    }
    self
      .registration
      .arm(self.pd, self.safe_point, self.ttl_s)
      .await?;
    self.last_renew = Instant::now();
    Ok(())
  }
}
