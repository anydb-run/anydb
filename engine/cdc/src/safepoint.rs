//! Storage-agnostic GC safe-point barriers and `delete_range` guard over `HlcTs`.
//!
//! A barrier identifier is namespaced by keyspace, slot and compute-node
//! nonce: `anydb_ks{keyspace_id}_{slot}_node_{nonce}_slot_{slot_id}`. Two
//! keyspaces, two engines, or two stateless compute nodes subscribed to the
//! same keyspace therefore never overwrite each other's protected timestamp.

use std::time::{Duration, Instant};

use anydb_base::{TSO_LOGICAL_BIT, Tso};
use anydb_spi_kv::KvStore;
use anydb_spi_type::{DeadlineMs, EngineId, KeyspaceCodec, KeyspaceSlot};
use hlc_clock::HlcTs;
use ihash::{HashMap, HashMapExt};

use crate::{Error, Result};

/// Default GC barrier lease in seconds.
pub const SAFE_POINT_TTL_S: i64 = 60;

/// Bitmask extracting the 18-bit logical counter from a [`Tso`].
const TSO_LOGICAL_MASK: u64 = (1_u64 << TSO_LOGICAL_BIT) - 1;

/// Converts a 64-bit `Tso` watermark into an [`HlcTs`].
#[inline]
#[must_use]
pub const fn tso_to_hlc(tso: Tso) -> HlcTs {
  HlcTs::new(tso.physical_ms(), (tso.0 & TSO_LOGICAL_MASK) as u32)
}

/// Projects an [`HlcTs`] into a 64-bit `Tso` watermark (valid when `logical < (1 << 18)`).
#[inline]
pub fn hlc_to_tso(hlc: HlcTs) -> Result<Tso> {
  Tso::compose(hlc.physical_ms, u64::from(hlc.logical)).map_err(Error::from)
}

/// Builds one keyspace-namespaced barrier identifier.
fn barrier_id(keyspace_id: u32, label: &str, slot: u64, node_nonce: Option<u64>) -> String {
  match node_nonce {
    Some(nonce) => format!("anydb_ks{keyspace_id}_{label}_node_{nonce}_slot_{slot}"),
    None => format!("anydb_ks{keyspace_id}_{label}_slot_{slot}"),
  }
}

/// Builds the stable barrier identifier of a wide (64-bit) slot.
#[must_use]
pub fn service_id_wide(keyspace_id: u32, engine: EngineId, slot: u64) -> String {
  barrier_id(keyspace_id, engine.keyspace_suffix(), slot, None)
}

/// One registered GC barrier pinned by a keyspace consumer.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct GcBarrier {
  /// Namespaced barrier identifier.
  pub barrier_id: String,
  /// Protected HLC safe point.
  pub safe_point: HlcTs,
  /// Monotonic expiration instant of this lease.
  pub expires_at: Instant,
}

/// Pure `HlcTs` GC safe-point state and `delete_range` coordinator for one keyspace.
#[derive(Debug, Clone)]
pub struct GcSafePoint {
  keyspace_id: u32,
  txn_safe_point: HlcTs,
  gc_safe_point: HlcTs,
  barrier_map: HashMap<String, GcBarrier>,
}

impl GcSafePoint {
  /// Creates a safe-point state for `keyspace_id` starting at `HlcTs::ZERO`.
  #[must_use]
  pub fn new(keyspace_id: u32) -> Self {
    Self {
      keyspace_id,
      txn_safe_point: HlcTs::ZERO,
      gc_safe_point: HlcTs::ZERO,
      barrier_map: HashMap::new(),
    }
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
    self
      .barrier_map
      .values()
      .map(|b| b.safe_point)
      .min()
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
    if safe_point < self.txn_safe_point {
      let requested = hlc_to_tso(safe_point).map_or(0, Tso::get);
      let floor = hlc_to_tso(self.txn_safe_point).map_or(0, Tso::get);
      return Err(Error::SafePointBehindFloor { requested, floor });
    }
    let ttl_u64 = u64::try_from(ttl_s).map_err(|_| Error::InvalidSafePointTtl)?;
    let expires_at = now + Duration::from_secs(ttl_u64);
    self.barrier_map.insert(
      barrier_id.to_owned(),
      GcBarrier {
        barrier_id: barrier_id.to_owned(),
        safe_point,
        expires_at,
      },
    );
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

  /// Validates that `[start, end)` stays inside `keyspace` and executes `KvStore::delete_range`.
  pub async fn delete_range<K: KvStore>(
    &self,
    store: &K,
    keyspace: &KeyspaceCodec,
    start: &[u8],
    end: &[u8],
    deadline: Option<DeadlineMs>,
  ) -> Result<u64> {
    if keyspace.id().get() != self.keyspace_id {
      return Err(Error::SafePointMismatch);
    }
    let (phys_start, phys_end) = keyspace.pack_range(start, end);
    keyspace.validate_physical_range(&phys_start, &phys_end)?;
    let fence = store.shard_fence(&phys_start)?;
    let deleted = store
      .delete_range(&[fence], &phys_start, &phys_end, deadline)
      .await?;
    Ok(deleted)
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
    if tail.is_empty() {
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
    hlc_to_tso(installed)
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
      Some(hlc) => hlc_to_tso(hlc),
      None => Ok(Tso::ZERO),
    }
  }
}

/// Throttled lease over one registered GC barrier.
pub struct SafePointLease {
  registration: SafePointRegistration,
  safe_point: Tso,
  ttl_s: i64,
  renew_after_s: u64,
  last_renew: Instant,
}

impl SafePointLease {
  /// Wraps one armed registration.
  #[must_use]
  pub fn new(
    registration: SafePointRegistration,
    safe_point: Tso,
    ttl_s: i64,
    renew_after_s: u64,
  ) -> Self {
    Self {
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
  pub fn renew_if_due(&mut self, gc: &mut GcSafePoint) -> Result<()> {
    if self.last_renew.elapsed().as_secs() < self.renew_after_s {
      return Ok(());
    }
    self.registration.arm(gc, self.safe_point, self.ttl_s)?;
    self.last_renew = Instant::now();
    Ok(())
  }
}
