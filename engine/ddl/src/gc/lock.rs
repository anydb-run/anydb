//! Keyspace safe-point control plane and `SYS_GC_LEASE` stamp guard.

use core::cell::RefCell;
use std::time::Instant;

use anydb_base::{TimeoutBudget, hlc_to_tso_u64, tso_physical_ms, tso_to_hlc_u64};
use anydb_catalog::{GcLease, gc_lease_key};
use anydb_cdc::GcSafePoint;
use anydb_spi_kv::{KvStore, KvTxn};
use ihash::HashMap;

use super::GcQueue;
use crate::error::{Error, Result, budget_deadline};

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

impl SafePointPlane for RefCell<GcSafePoint> {
  fn gc_bound(&self, keyspace_id: u32) -> Result<GcBound> {
    let sp = self.borrow();
    if sp.keyspace_id() != keyspace_id {
      return Err(anydb_cdc::Error::SafePointMismatch.into());
    }
    GcBound::from_safe_point(&sp)
  }

  fn advance_txn_safe_point(&self, keyspace_id: u32, target: u64, now: Instant) -> Result<u64> {
    let mut sp = self.borrow_mut();
    if sp.keyspace_id() != keyspace_id {
      return Err(anydb_cdc::Error::SafePointMismatch.into());
    }
    let next = sp.advance_txn_safe_point(tso_to_hlc_u64(target), now);
    Ok(hlc_to_tso_u64(next)?)
  }

  fn advance_gc_safe_point(&self, keyspace_id: u32, target: u64, now: Instant) -> Result<u64> {
    let mut sp = self.borrow_mut();
    if sp.keyspace_id() != keyspace_id {
      return Err(anydb_cdc::Error::SafePointMismatch.into());
    }
    let next = sp.advance_gc_safe_point(tso_to_hlc_u64(target), now);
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
    let mut sp = self.borrow_mut();
    if sp.keyspace_id() != keyspace_id {
      return Err(anydb_cdc::Error::SafePointMismatch.into());
    }
    let next = sp.set_barrier(barrier_id, tso_to_hlc_u64(barrier_ts), ttl_s, now)?;
    Ok(hlc_to_tso_u64(next)?)
  }

  fn delete_barrier(
    &self,
    keyspace_id: u32,
    barrier_id: &str,
    now: Instant,
  ) -> Result<Option<u64>> {
    let mut sp = self.borrow_mut();
    if sp.keyspace_id() != keyspace_id {
      return Err(anydb_cdc::Error::SafePointMismatch.into());
    }
    Ok(
      sp.delete_barrier(barrier_id, now)?
        .map(hlc_to_tso_u64)
        .transpose()?,
    )
  }
}

/// Multi-keyspace in-memory [`SafePointPlane`] backed by [`GcSafePoint`].
#[derive(Debug, Default)]
pub struct SafePointSet {
  map: RefCell<HashMap<u32, GcSafePoint>>,
}

impl SafePointSet {
  /// Creates an empty safe-point registry.
  pub fn new() -> Self {
    Self::default()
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
  }

  /// Returns a snapshot clone of `keyspace_id`'s safe-point state, if any.
  pub fn get(&self, keyspace_id: u32) -> Option<GcSafePoint> {
    self.map.borrow().get(&keyspace_id).cloned()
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
    let mut map = self.map.borrow_mut();
    let sp = map
      .entry(keyspace_id)
      .or_insert_with(|| GcSafePoint::new(keyspace_id));
    let next = sp.advance_txn_safe_point(tso_to_hlc_u64(target), now);
    Ok(hlc_to_tso_u64(next)?)
  }

  fn advance_gc_safe_point(&self, keyspace_id: u32, target: u64, now: Instant) -> Result<u64> {
    let mut map = self.map.borrow_mut();
    let sp = map
      .entry(keyspace_id)
      .or_insert_with(|| GcSafePoint::new(keyspace_id));
    let next = sp.advance_gc_safe_point(tso_to_hlc_u64(target), now);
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
    let mut map = self.map.borrow_mut();
    let sp = map
      .entry(keyspace_id)
      .or_insert_with(|| GcSafePoint::new(keyspace_id));
    let next = sp.set_barrier(barrier_id, tso_to_hlc_u64(barrier_ts), ttl_s, now)?;
    Ok(hlc_to_tso_u64(next)?)
  }

  fn delete_barrier(
    &self,
    keyspace_id: u32,
    barrier_id: &str,
    now: Instant,
  ) -> Result<Option<u64>> {
    let mut map = self.map.borrow_mut();
    let sp = map
      .entry(keyspace_id)
      .or_insert_with(|| GcSafePoint::new(keyspace_id));
    Ok(
      sp.delete_barrier(barrier_id, now)?
        .map(hlc_to_tso_u64)
        .transpose()?,
    )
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
    let deadline = budget_deadline(budget)?;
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
