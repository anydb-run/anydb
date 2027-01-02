//! Storage-agnostic GC safe-point barriers and keyspace range validation over `HlcTs`.
//!
//! A barrier identifier is namespaced by keyspace, slot and compute-node
//! nonce: `anydb_ks{keyspace_id}_{slot}_node_{nonce}_slot_{slot_id}`. Two
//! keyspaces, two engines, or two stateless compute nodes subscribed to the
//! same keyspace therefore never overwrite each other's protected timestamp.

use std::{
  rc::Rc,
  time::{Duration, Instant},
};

use anydb_base::{Error as BaseError, Tso, hlc_to_tso, tso_to_hlc};
use anydb_spi_type::{EngineId, KeyspaceCodec, KeyspaceSlot};
use hlc_clock::HlcTs;
use ihash::{HashMap, HashMapExt};

use crate::{Error, Result};

/// Default GC barrier lease in seconds.
pub const SAFE_POINT_TTL_S: i64 = 60;

/// Default maximum number of active GC barriers tracked per keyspace.
const DEFAULT_MAX_SAFE_POINT_BARRIERS: usize = 4096;

/// Validates that logical half-open range `[start, end)` packs into a valid
/// non-empty physical range inside `keyspace`.
pub fn validate_keyspace_range(keyspace: &KeyspaceCodec, start: &[u8], end: &[u8]) -> Result<()> {
  let (phys_start, phys_end) = keyspace.pack_range(start, end);
  keyspace.validate_physical_range(&phys_start, &phys_end)?;
  Ok(())
}

/// Builds one keyspace-namespaced barrier identifier for a compute node slot.
fn barrier_id(keyspace_id: u32, label: &str, slot: u64, node_nonce: u64) -> String {
  format!("anydb_ks{keyspace_id}_{label}_node_{node_nonce}_slot_{slot}")
}

/// One registered GC barrier pinned by a keyspace consumer.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct GcBarrier {
  /// Namespaced barrier identifier.
  pub barrier_id: Rc<str>,
  /// Protected HLC safe point.
  pub safe_point: HlcTs,
  /// Monotonic expiration instant of this lease.
  pub expires_at: Instant,
}

/// Pure `HlcTs` GC safe-point state for one keyspace.
#[derive(Debug, Clone)]
pub struct GcSafePoint {
  keyspace_id: u32,
  txn_safe_point: HlcTs,
  gc_safe_point: HlcTs,
  barrier_map: HashMap<Rc<str>, GcBarrier>,
  max_barriers: usize,
}

impl GcSafePoint {
  /// Creates a safe-point state for `keyspace_id` starting at `HlcTs::ZERO`.
  #[must_use]
  pub fn new(keyspace_id: u32) -> Self {
    Self::with_max_barriers(keyspace_id, DEFAULT_MAX_SAFE_POINT_BARRIERS)
  }

  /// Creates a safe-point state bounded to at most `max_barriers` registered barriers.
  #[must_use]
  pub fn with_max_barriers(keyspace_id: u32, max_barriers: usize) -> Self {
    Self {
      keyspace_id,
      txn_safe_point: HlcTs::ZERO,
      gc_safe_point: HlcTs::ZERO,
      barrier_map: HashMap::new(),
      max_barriers: max_barriers.max(1),
    }
  }

  /// Maximum number of simultaneous GC barriers retained by this coordinator.
  #[inline]
  #[must_use]
  pub const fn max_barriers(&self) -> usize {
    self.max_barriers
  }

  /// Keyspace identifier owned by this safe-point coordinator.
  #[inline]
  pub const fn keyspace_id(&self) -> u32 {
    self.keyspace_id
  }

  /// Current transaction safe-point floor.
  #[inline]
  pub const fn txn_safe_point(&self) -> HlcTs {
    self.txn_safe_point
  }

  /// Current GC compaction safe point.
  #[inline]
  pub const fn gc_safe_point(&self) -> HlcTs {
    self.gc_safe_point
  }

  /// Number of live (unexpired) barriers at `now`.
  pub fn active_barrier_cnt(&mut self, now: Instant) -> usize {
    self.prune_expired(now);
    self.barrier_map.len()
  }

  /// Minimum protected timestamp across all active barriers at `now`.
  pub fn barrier_floor(&mut self, now: Instant) -> Option<HlcTs> {
    self.prune_expired(now);
    self.barrier_map.values().map(|b| b.safe_point).min()
  }

  /// Installs or renews a namespaced GC barrier.
  pub fn set_barrier(
    &mut self,
    barrier_id: &str,
    safe_point: HlcTs,
    ttl_s: i64,
    now: Instant,
  ) -> Result<HlcTs> {
    if ttl_s <= 0 {
      return Err(Error::InvalidSafePointTtl);
    }
    if safe_point == HlcTs::ZERO {
      return Err(Error::ZeroSafePoint);
    }
    SafePointRegistration::validate_service_id(self.keyspace_id, barrier_id)?;
    self.prune_expired(now);
    if !self.barrier_map.contains_key(barrier_id) && self.barrier_map.len() >= self.max_barriers {
      return Err(Error::Base(BaseError::LimitExceeded(
        "cdc safe point barrier limit exceeded",
      )));
    }
    if safe_point < self.txn_safe_point {
      let requested = hlc_to_tso(safe_point).map_or(0, Tso::get);
      let floor = hlc_to_tso(self.txn_safe_point).map_or(0, Tso::get);
      return Err(Error::SafePointBehindFloor { requested, floor });
    }
    let ttl_u64 = u64::try_from(ttl_s).map_err(|_| Error::InvalidSafePointTtl)?;
    let expires_at = now
      .checked_add(Duration::from_secs(ttl_u64))
      .ok_or(Error::InvalidSafePointTtl)?;
    if let Some(existing) = self.barrier_map.get_mut(barrier_id) {
      existing.safe_point = safe_point;
      existing.expires_at = expires_at;
    } else {
      let key: Rc<str> = Rc::from(barrier_id);
      self.barrier_map.insert(
        Rc::clone(&key),
        GcBarrier {
          barrier_id: key,
          safe_point,
          expires_at,
        },
      );
    }
    Ok(safe_point)
  }

  /// Removes a barrier and returns the minimum remaining barrier timestamp, if any.
  pub fn delete_barrier(&mut self, barrier_id: &str, now: Instant) -> Result<Option<HlcTs>> {
    SafePointRegistration::validate_service_id(self.keyspace_id, barrier_id)?;
    self.barrier_map.remove(barrier_id);
    Ok(self.barrier_floor(now))
  }

  /// Advances `txn_safe_point` toward `target`, clamped by the active barrier floor.
  pub fn advance_txn_safe_point(&mut self, target: HlcTs, now: Instant) -> HlcTs {
    let clamped = match self.barrier_floor(now) {
      Some(floor) => target.min(floor),
      None => target,
    };
    if clamped > self.txn_safe_point {
      self.txn_safe_point = clamped;
    }
    self.txn_safe_point
  }

  /// Advances `gc_safe_point` toward `target`, clamped by `txn_safe_point` and barriers.
  pub fn advance_gc_safe_point(&mut self, target: HlcTs, now: Instant) -> HlcTs {
    let txn_floor = self.advance_txn_safe_point(target, now);
    let clamped = target.min(txn_floor);
    if clamped > self.gc_safe_point {
      self.gc_safe_point = clamped;
    }
    self.gc_safe_point
  }

  fn prune_expired(&mut self, now: Instant) {
    self
      .barrier_map
      .retain(|_, barrier| barrier.expires_at > now);
  }
}

/// One keyspace-namespaced GC barrier registration.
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
  #[must_use]
  pub fn new(keyspace: &KeyspaceCodec, slot: KeyspaceSlot, slot_id: u64, node_nonce: u64) -> Self {
    let keyspace_id = keyspace.id().get();
    Self {
      keyspace_id,
      slot,
      slot_id,
      node_nonce,
      service_id: barrier_id(keyspace_id, slot.suffix(), slot_id, node_nonce),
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
  pub const fn engine(&self) -> Option<EngineId> {
    match self.slot {
      KeyspaceSlot::Sys => None,
      KeyspaceSlot::Engine(engine) => Some(engine),
    }
  }

  /// 64-bit slot identity.
  #[inline]
  pub const fn slot_id(&self) -> u64 {
    self.slot_id
  }

  /// Compute-node nonce that made this barrier instance unique.
  #[inline]
  pub const fn node_nonce(&self) -> u64 {
    self.node_nonce
  }

  /// Barrier identifier string.
  #[inline]
  pub fn service_id(&self) -> &str {
    &self.service_id
  }

  /// Whether this registration protects exactly `keyspace` and `slot`.
  #[must_use]
  pub fn matches(&self, keyspace: &KeyspaceCodec, slot: KeyspaceSlot) -> bool {
    self.keyspace_id == keyspace.id().get() && self.slot == slot
  }

  /// Validates that `service_id` is namespaced for `keyspace_id`.
  pub fn validate_service_id(keyspace_id: u32, service_id: &str) -> Result<()> {
    let rest = service_id
      .strip_prefix("anydb_ks")
      .ok_or(Error::InvalidServiceId)?;
    let (id_str, tail) = rest.split_once('_').ok_or(Error::InvalidServiceId)?;
    let canonical_id = id_str == "0"
      || (id_str
        .bytes()
        .next()
        .is_some_and(|b| matches!(b, b'1'..=b'9'))
        && id_str.bytes().all(|b| b.is_ascii_digit()));
    if !canonical_id
      || tail.is_empty()
      || service_id.len() > 256
      || !tail
        .bytes()
        .all(|b| b.is_ascii_alphanumeric() || b == b'_' || b == b'-')
    {
      return Err(Error::InvalidServiceId);
    }
    let parsed: u32 = id_str.parse().map_err(|_| Error::InvalidServiceId)?;
    if parsed != keyspace_id {
      return Err(Error::InvalidServiceId);
    }
    Ok(())
  }

  /// Whether `service_id` belongs to `keyspace_id`.
  #[must_use]
  pub fn is_namespaced(keyspace_id: u32, service_id: &str) -> bool {
    Self::validate_service_id(keyspace_id, service_id).is_ok()
  }

  /// Installs or renews the GC barrier at `safe_point` inside `gc`.
  pub fn arm(&self, gc: &mut GcSafePoint, safe_point: Tso, ttl_s: i64) -> Result<Tso> {
    if ttl_s <= 0 {
      return Err(Error::InvalidSafePointTtl);
    }
    if safe_point == Tso::ZERO {
      return Err(Error::ZeroSafePoint);
    }
    Self::validate_service_id(self.keyspace_id, &self.service_id)?;
    if gc.keyspace_id() != self.keyspace_id {
      return Err(Error::SafePointMismatch);
    }
    let installed = gc.set_barrier(
      &self.service_id,
      tso_to_hlc(safe_point),
      ttl_s,
      Instant::now(),
    )?;
    Ok(hlc_to_tso(installed)?)
  }

  /// Renews the barrier with the default lease.
  pub fn arm_default(&self, gc: &mut GcSafePoint, safe_point: Tso) -> Result<Tso> {
    self.arm(gc, safe_point, SAFE_POINT_TTL_S)
  }

  /// Removes the registration and returns the minimum remaining barrier floor.
  pub fn release(&self, gc: &mut GcSafePoint) -> Result<Tso> {
    if gc.keyspace_id() != self.keyspace_id {
      return Err(Error::SafePointMismatch);
    }
    let floor = gc.delete_barrier(&self.service_id, Instant::now())?;
    match floor {
      Some(hlc) => Ok(hlc_to_tso(hlc)?),
      None => Ok(Tso::ZERO),
    }
  }
}
