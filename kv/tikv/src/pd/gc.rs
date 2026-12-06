//! GC safe points, keyspace-scoped barriers and range destruction.

use std::{string::String, time::Instant};

use anydb_base::TimeoutBudget;

use crate::{
  backend::KvClient,
  error::{KvError, KvResult},
  keyspace::{KeyspaceCodec, MIN_PHYSICAL_TABLE_ID, unsafe_destroy_range},
};

/// One logical range destruction task.
pub type DestroyRangePair = (Vec<u8>, Vec<u8>);

/// One GC barrier installed on a keyspace.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct GcBarrier {
  /// Caller chosen barrier identifier.
  pub barrier_id: String,
  /// Timestamp the barrier protects.
  pub barrier_ts: u64,
  /// Seconds before the barrier expires.
  pub ttl_second: i64,
}

/// PD 9 GC state of one keyspace.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct GcState {
  /// Whether the keyspace owns an independent GC safe point.
  pub is_keyspace_level_gc: bool,
  /// Transaction safe point the barriers pin.
  pub txn_safe_point: u64,
  /// GC safe point derived from the transaction safe point and GC lifetime.
  pub gc_safe_point: u64,
  /// Barriers currently installed on the keyspace.
  pub barrier_li: Vec<GcBarrier>,
}

impl GcState {
  /// Returns the smallest installed barrier timestamp, or zero when unbarred.
  #[inline]
  pub fn barrier_floor(&self) -> u64 {
    self
      .barrier_li
      .iter()
      .map(|barrier| barrier.barrier_ts)
      .min()
      .unwrap_or(0)
  }
}

/// Result of one transaction safe-point advancement.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct TxnSafePointAdvance {
  /// Safe point before the update.
  pub old_txn_safe_point: u64,
  /// Safe point after the update.
  pub new_txn_safe_point: u64,
  /// Human readable reason when the safe point was not advanced.
  pub blocker_description: String,
}

/// Earliest timestamp still needed by every GC participant of one keyspace.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct GcBound {
  /// Transaction safe point pinned by barriers.
  pub txn_safe_point: u64,
  /// GC safe point derived from the transaction safe point.
  pub gc_safe_point: u64,
}

impl GcBound {
  /// Builds the bound reported by one PD GC state.
  #[inline]
  pub const fn from_state(state: &GcState) -> Self {
    Self {
      txn_safe_point: state.txn_safe_point,
      gc_safe_point: state.gc_safe_point,
    }
  }

  /// Earliest point protected by either boundary.
  #[inline]
  pub const fn min(self) -> u64 {
    if self.gc_safe_point < self.txn_safe_point {
      self.gc_safe_point
    } else {
      self.txn_safe_point
    }
  }

  /// Whether a range dropped at `drop_ts` is no longer visible to any reader.
  #[inline]
  pub const fn allows_destroy(self, drop_ts: u64) -> bool {
    self.min() >= drop_ts
  }
}

/// PD 9 GC barrier operations used by the GC coordinator.
pub trait GcPd {
  /// Reads the GC state of one keyspace.
  fn get_gc_state(&self, keyspace_id: u32) -> impl Future<Output = KvResult<GcState>>;

  /// Advances the transaction safe point of one keyspace.
  fn advance_txn_safe_point(
    &self,
    keyspace_id: u32,
    target: u64,
  ) -> impl Future<Output = KvResult<TxnSafePointAdvance>>;

  /// Installs or replaces one GC barrier.
  fn set_gc_barrier(
    &self,
    keyspace_id: u32,
    barrier_id: &str,
    barrier_ts: u64,
    ttl_second: i64,
  ) -> impl Future<Output = KvResult<GcBarrier>>;

  /// Removes one GC barrier.
  fn delete_gc_barrier(
    &self,
    keyspace_id: u32,
    barrier_id: &str,
  ) -> impl Future<Output = KvResult<GcBarrier>>;
}

/// Per-keyspace GC coordinator.
///
/// Only the lease holder registered through `SYS_GC_LEASE` calls this type.
/// Every barrier identifier is namespaced by keyspace so two instances can
/// never overwrite each other's protected timestamp.
#[derive(Debug, Clone)]
pub struct GcCoordinator {
  keyspace: KeyspaceCodec,
  barrier_id: String,
}

impl GcCoordinator {
  /// Builds the coordinator and its namespaced barrier identifier.
  pub fn new(keyspace: &KeyspaceCodec, slot: u16) -> Self {
    Self {
      keyspace: keyspace.clone(),
      barrier_id: format!("anydb_ks{}_slot_{slot}", keyspace.id().get()),
    }
  }

  /// Namespaced barrier identifier.
  #[inline]
  pub fn service_id(&self) -> &str {
    &self.barrier_id
  }

  /// Validates that `barrier_id` belongs to `keyspace_id`.
  pub fn validate_service_id(keyspace_id: u32, barrier_id: &str) -> bool {
    let prefix = format!("anydb_ks{keyspace_id}_");
    barrier_id.starts_with(prefix.as_str())
  }

  /// Installs the barrier and advances the transaction safe point.
  pub async fn advance<P: GcPd>(
    &self,
    pd: &P,
    lease_held: bool,
    candidate: u64,
    ttl: i64,
  ) -> KvResult<GcBound> {
    let ks = self.keyspace.id().get();
    if !lease_held {
      return Ok(GcBound::from_state(&pd.get_gc_state(ks).await?));
    }
    pd.set_gc_barrier(ks, &self.barrier_id, candidate, ttl)
      .await?;
    pd.advance_txn_safe_point(ks, candidate).await?;
    Ok(GcBound::from_state(&pd.get_gc_state(ks).await?))
  }

  /// Destroys the eligible ranges once both safe points passed `drop_ts`.
  ///
  /// Every range is guarded by the keyspace choke point and sent to every live
  /// replica store through the backend. An ineligible batch is left untouched.
  pub async fn drain_destroy<B: KvClient>(
    &self,
    backend: &B,
    safe_point: GcBound,
    drop_ts: u64,
    range_li: &[DestroyRangePair],
  ) -> KvResult<usize> {
    if backend.keyspace().id() != self.keyspace.id() {
      return Err(KvError::InvalidKeyspace(
        "destroy backend keyspace mismatch",
      ));
    }
    if !safe_point.allows_destroy(drop_ts) {
      return Ok(0);
    }
    let mut done = 0;
    for (start, end) in range_li {
      unsafe_destroy_range(
        backend,
        start,
        end,
        MIN_PHYSICAL_TABLE_ID,
        TimeoutBudget::empty(),
        Instant::now(),
      )
      .await?;
      done += 1;
    }
    Ok(done)
  }
}
