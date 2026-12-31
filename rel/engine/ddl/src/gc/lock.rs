//! Keyspace safe-point control plane, `SYS_GC_LEASE` stamp guard, and floor-hook cache.

use core::cell::RefCell;
use std::{fmt, rc::Rc, time::Instant};

use anydb_base::{TimeoutBudget, hlc_to_tso_u64, tso_physical_ms, tso_to_hlc_u64};
use anydb_catalog::{GcLease, gc_lease_key};
use anydb_cdc::{GcSafePoint, SafePointRegistration};
use anydb_spi_kv::{KvStore, KvTxn};
use ihash::{HashMap, HashMapExt};
use log::warn;

use super::{
  GcQueue,
  kv_plane::{kv_delete_barrier, kv_load_watermark, kv_set_barrier, scan_kv_barriers_in_txn},
};
use crate::error::{Error, Result};

/// Synchronous callback notifying an engine core when its local barrier floor changes.
///
/// The hook owns whatever engine handle it needs instead of an opaque key, so a
/// host can lend a weak reference to its own core state.
pub type SafePointFloorHook = Rc<dyn Fn(Option<u64>)>;

/// Caller-held `SYS_GC_LEASE` identity stamped on GC requests.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct GcLeaseStamp {
  /// Keyspace identifier protected by `SYS_GC_LEASE`.
  pub keyspace_id: u32,
  /// Owner nonce of the holding node.
  pub owner_id: [u8; 16],
  /// Fencing epoch stored on `SYS_GC_LEASE`.
  pub lease_epoch: u64,
}

/// Safe-point pair gating logical task retirement for one keyspace.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct GcBound {
  /// Oldest timestamp still protected for transaction reads.
  pub txn_safe_point: u64,
  /// Oldest timestamp eligible for physical range deletion.
  pub gc_safe_point: u64,
}

impl GcBound {
  /// Extracts the safe-point pair from a CDC keyspace safe-point state.
  pub fn from_safe_point(safe_point: &GcSafePoint) -> Result<Self> {
    Ok(Self {
      txn_safe_point: hlc_to_tso_u64(safe_point.txn_safe_point())?,
      gc_safe_point: hlc_to_tso_u64(safe_point.gc_safe_point())?,
    })
  }

  /// Lower bound across `txn_safe_point` and `gc_safe_point`.
  #[inline]
  pub const fn min(self) -> u64 {
    if self.txn_safe_point < self.gc_safe_point {
      self.txn_safe_point
    } else {
      self.gc_safe_point
    }
  }

  /// Whether a finalised task dropped at `drop_ts` can be safely deleted.
  #[inline]
  pub const fn allows_destroy(self, drop_ts: u64) -> bool {
    let bound = self.min();
    bound != 0 && drop_ts != 0 && drop_ts <= bound
  }
}

/// Control-plane coordinator tracking keyspace safe points and CDC barriers.
pub trait SafePointPlane {
  /// Current transaction and GC safe points of `keyspace_id`.
  fn gc_bound(&self, keyspace_id: u32) -> Result<GcBound>;

  /// Advances `txn_safe_point` of `keyspace_id` toward `target`, clamped by active barriers.
  fn advance_txn_safe_point(&self, keyspace_id: u32, target: u64, now: Instant) -> Result<u64>;

  /// Advances `gc_safe_point` of `keyspace_id` toward `target`, clamped by `txn_safe_point`.
  fn advance_gc_safe_point(&self, keyspace_id: u32, target: u64, now: Instant) -> Result<u64>;

  /// Installs or renews one GC barrier on `keyspace_id`.
  fn set_barrier(
    &self,
    keyspace_id: u32,
    barrier_id: &str,
    barrier_ts: u64,
    ttl_s: i64,
    now: Instant,
  ) -> Result<u64>;

  /// Deletes one GC barrier from `keyspace_id`.
  fn delete_barrier(&self, keyspace_id: u32, barrier_id: &str, now: Instant)
  -> Result<Option<u64>>;
}

/// Multi-keyspace safe-point plane combining local barrier caching with durable
/// KV persistence inside `SYS_GC_LEASE` and optional core snapshot synchronization.
#[derive(Default)]
pub struct SafePointSet {
  map: RefCell<HashMap<u32, GcSafePoint>>,
  hook: Option<SafePointFloorHook>,
}

impl fmt::Debug for SafePointSet {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    f.debug_struct("SafePointSet")
      .field("map", &self.map)
      .field("hooked", &self.hook.is_some())
      .finish()
  }
}

impl SafePointSet {
  /// Creates an empty in-memory safe-point registry (for isolated tests).
  pub fn new() -> Self {
    Self::default()
  }

  /// Creates a safe-point registry wired to report active barrier floor changes to a host hook.
  pub fn with_floor_hook(hook: SafePointFloorHook) -> Self {
    Self {
      map: RefCell::new(HashMap::new()),
      hook: Some(hook),
    }
  }

  /// Registers `keyspace_id` with a fresh [`GcSafePoint`] if not present.
  pub fn register(&self, keyspace_id: u32) {
    self
      .map
      .borrow_mut()
      .entry(keyspace_id)
      .or_insert_with(|| GcSafePoint::new(keyspace_id));
  }

  /// Inserts or replaces the safe-point state of `safe_point.keyspace_id()`.
  pub fn insert(&self, safe_point: GcSafePoint) {
    self
      .map
      .borrow_mut()
      .insert(safe_point.keyspace_id(), safe_point);
    self.notify_global_floor(Instant::now());
  }

  /// Returns a snapshot clone of `keyspace_id`'s safe-point state, if any.
  pub fn get(&self, keyspace_id: u32) -> Option<GcSafePoint> {
    self.map.borrow().get(&keyspace_id).cloned()
  }

  /// Prunes expired local barriers across all registered keyspaces and updates the host hook.
  pub fn sync_expired(&self, now: Instant) {
    self.notify_global_floor(now);
  }

  fn notify_global_floor(&self, now: Instant) {
    self.notify_global_floor_with(now, None);
  }

  fn notify_global_floor_with(&self, now: Instant, extra_floor: Option<u64>) {
    let Some(hook) = self.hook.as_ref() else {
      return;
    };
    let mut map = self.map.borrow_mut();
    let mut floor: Option<u64> = extra_floor.filter(|ts| *ts != 0);
    for sp in map.values_mut() {
      if let Some(hlc) = sp.barrier_floor(now)
        && let Ok(ts) = hlc_to_tso_u64(hlc)
        && ts != 0
      {
        floor = Some(floor.map_or(ts, |cur| cur.min(ts)));
      }
    }
    drop(map);
    hook(floor);
  }

  /// Advances local watermark cache up to the durable KV floor without lowering it.
  pub(super) fn sync_kv_watermark(&self, keyspace_id: u32, kv: GcBound) {
    if kv == GcBound::default() {
      return;
    }
    let now = Instant::now();
    let mut map = self.map.borrow_mut();
    let sp = map
      .entry(keyspace_id)
      .or_insert_with(|| GcSafePoint::new(keyspace_id));
    if kv.txn_safe_point > 0 {
      let _ = sp.advance_txn_safe_point(tso_to_hlc_u64(kv.txn_safe_point), now);
    }
    if kv.gc_safe_point > 0 {
      let _ = sp.advance_gc_safe_point(tso_to_hlc_u64(kv.gc_safe_point), now);
    }
  }

  /// Persists or renews a keyspace-namespaced GC barrier in `SYS_GC_LEASE` and updates local state.
  pub async fn set_kv_barrier<B: KvStore>(
    &self,
    backend: &B,
    (keyspace_id, barrier_id): (u32, &str),
    barrier_ts: u64,
    ttl_s: i64,
    budget: TimeoutBudget,
  ) -> Result<u64> {
    if ttl_s <= 0 {
      return Err(anydb_cdc::Error::InvalidSafePointTtl.into());
    }
    if barrier_ts == 0 {
      return Err(anydb_cdc::Error::ZeroSafePoint.into());
    }
    SafePointRegistration::validate_service_id(keyspace_id, barrier_id)?;
    let local_floor = self
      .map
      .borrow()
      .get(&keyspace_id)
      .and_then(|sp| hlc_to_tso_u64(sp.txn_safe_point()).ok())
      .unwrap_or_default();
    if barrier_ts < local_floor {
      return Err(
        anydb_cdc::Error::SafePointBehindFloor {
          requested: barrier_ts,
          floor: local_floor,
        }
        .into(),
      );
    }

    let (installed, durable_bound) = kv_set_barrier(
      backend,
      (keyspace_id, barrier_id),
      barrier_ts,
      ttl_s,
      budget,
    )
    .await?;
    self.sync_kv_watermark(keyspace_id, durable_bound);
    let now = Instant::now();
    match self.set_barrier(keyspace_id, barrier_id, installed, ttl_s, now) {
      Ok(floor) => Ok(floor),
      Err(err) => {
        // KV already committed the authoritative barrier row; keep that
        // registration valid and notify the floor hook instead of failing
        // back to the caller with an unowned orphan barrier in KV.
        warn!(
          "local safe-point barrier sync failed after KV commit for keyspace {keyspace_id} barrier {barrier_id}: {err}"
        );
        self.notify_global_floor_with(now, Some(installed));
        Ok(installed)
      }
    }
  }

  /// Removes a durable GC barrier from `SYS_GC_LEASE` and returns the remaining live barrier floor.
  pub async fn delete_kv_barrier<B: KvStore>(
    &self,
    backend: &B,
    keyspace_id: u32,
    barrier_id: &str,
    budget: TimeoutBudget,
  ) -> Result<Option<u64>> {
    let kv_floor = kv_delete_barrier(backend, keyspace_id, barrier_id, budget).await?;
    let local_floor = self.delete_barrier(keyspace_id, barrier_id, Instant::now())?;
    Ok(match (kv_floor, local_floor) {
      (Some(a), Some(b)) => Some(a.min(b)),
      (Some(a), None) => Some(a),
      (None, Some(b)) => Some(b),
      (None, None) => None,
    })
  }

  /// Loads the durable `(txn_safe_point, gc_safe_point)` watermark merged with local state
  /// and clamped by any live KV barrier.
  pub async fn kv_gc_bound<B: KvStore>(
    &self,
    backend: &B,
    keyspace_id: u32,
    budget: TimeoutBudget,
  ) -> Result<GcBound> {
    let kv = kv_load_watermark(backend, keyspace_id, budget).await?;
    self.sync_kv_watermark(keyspace_id, kv);
    let local = self.gc_bound(keyspace_id)?;
    let mut merged = GcBound {
      txn_safe_point: kv.txn_safe_point.max(local.txn_safe_point),
      gc_safe_point: kv.gc_safe_point.max(local.gc_safe_point),
    };
    if merged != kv {
      let deadline = budget.effective_deadline_checked()?;
      let txn = backend.begin(deadline).await?;
      let scanned = match hlc_to_tso_u64(txn.start_ts()) {
        Ok(now_ts) => {
          scan_kv_barriers_in_txn(&txn, keyspace_id, tso_physical_ms(now_ts), deadline).await
        }
        Err(err) => Err(err.into()),
      };
      let _ = txn.rollback().await;
      if let (Some(floor), _) = scanned? {
        merged.txn_safe_point = merged.txn_safe_point.min(floor);
        merged.gc_safe_point = merged.gc_safe_point.min(floor);
      }
    }
    Ok(merged)
  }
}

impl SafePointPlane for SafePointSet {
  fn gc_bound(&self, keyspace_id: u32) -> Result<GcBound> {
    let mut map = self.map.borrow_mut();
    let sp = map
      .entry(keyspace_id)
      .or_insert_with(|| GcSafePoint::new(keyspace_id));
    GcBound::from_safe_point(sp)
  }

  fn advance_txn_safe_point(&self, keyspace_id: u32, target: u64, now: Instant) -> Result<u64> {
    let next = {
      let mut map = self.map.borrow_mut();
      let sp = map
        .entry(keyspace_id)
        .or_insert_with(|| GcSafePoint::new(keyspace_id));
      sp.advance_txn_safe_point(tso_to_hlc_u64(target), now)
    };
    self.notify_global_floor(now);
    Ok(hlc_to_tso_u64(next)?)
  }

  fn advance_gc_safe_point(&self, keyspace_id: u32, target: u64, now: Instant) -> Result<u64> {
    let next = {
      let mut map = self.map.borrow_mut();
      let sp = map
        .entry(keyspace_id)
        .or_insert_with(|| GcSafePoint::new(keyspace_id));
      sp.advance_gc_safe_point(tso_to_hlc_u64(target), now)
    };
    self.notify_global_floor(now);
    Ok(hlc_to_tso_u64(next)?)
  }

  fn set_barrier(
    &self,
    keyspace_id: u32,
    barrier_id: &str,
    barrier_ts: u64,
    ttl_s: i64,
    now: Instant,
  ) -> Result<u64> {
    let next = {
      let mut map = self.map.borrow_mut();
      let sp = map
        .entry(keyspace_id)
        .or_insert_with(|| GcSafePoint::new(keyspace_id));
      sp.set_barrier(barrier_id, tso_to_hlc_u64(barrier_ts), ttl_s, now)?
    };
    self.notify_global_floor(now);
    Ok(hlc_to_tso_u64(next)?)
  }

  fn delete_barrier(
    &self,
    keyspace_id: u32,
    barrier_id: &str,
    now: Instant,
  ) -> Result<Option<u64>> {
    let next = {
      let mut map = self.map.borrow_mut();
      let sp = map
        .entry(keyspace_id)
        .or_insert_with(|| GcSafePoint::new(keyspace_id));
      sp.delete_barrier(barrier_id, now)?
        .map(hlc_to_tso_u64)
        .transpose()?
    };
    self.notify_global_floor(now);
    Ok(next)
  }
}

impl GcQueue {
  /// Verifies that `stamp` is the live `SYS_GC_LEASE` of `keyspace_id` on
  /// `backend` before any safe point or range is mutated.
  pub(super) async fn verify_stamp<B: KvStore>(
    backend: &B,
    keyspace_id: u32,
    stamp: GcLeaseStamp,
    budget: TimeoutBudget,
  ) -> Result<()> {
    if stamp.keyspace_id != keyspace_id {
      return Err(anydb_cdc::Error::SafePointMismatch.into());
    }
    if stamp.lease_epoch == 0 {
      return Err(Error::LeaseLost);
    }
    let deadline = budget.effective_deadline_checked()?;
    let txn = backend.begin(deadline).await?;
    let now_ts = hlc_to_tso_u64(txn.start_ts())?;
    let now_ms = tso_physical_ms(now_ts);
    let lease_key = gc_lease_key(stamp.keyspace_id);
    let raw = match txn.get(&lease_key, deadline).await {
      Ok(val) => {
        let _ = txn.rollback().await;
        val
      }
      Err(err) => {
        let _ = txn.rollback().await;
        return Err(err.into());
      }
    };
    let Some(bytes) = raw else {
      return Err(Error::LeaseLost);
    };
    let lease = GcLease::decode(&bytes)?;
    if !lease.is_live(now_ms)
      || lease.lease_epoch != stamp.lease_epoch
      || lease.owner_id.get() != stamp.owner_id
    {
      return Err(Error::LeaseLost);
    }
    Ok(())
  }
}
