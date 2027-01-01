//! Authoritative KV-backed safe-point coordinator pairing a KV store with `SafePointSet`.

use std::{rc::Rc, time::Instant};

use anydb_base::TimeoutBudget;
use anydb_spi_kv::KvStore;

use super::{GcBound, SafePointPlane, SafePointSet};
use crate::error::Result;

/// Single authoritative KV-backed safe-point coordinator pairing a storage backend
/// with an optional local floor-hook cache (`SafePointSet`).
#[derive(Clone)]
pub struct KvSafePointPlane<B: KvStore> {
  backend: B,
  cache: Rc<SafePointSet>,
}

impl<B: KvStore> KvSafePointPlane<B> {
  /// Creates a KV-authoritative safe-point plane with a fresh local cache.
  #[must_use]
  pub fn new(backend: B) -> Self {
    Self {
      backend,
      cache: Rc::new(SafePointSet::new()),
    }
  }

  /// Wraps an existing floor-hook cache alongside the authoritative KV backend.
  #[must_use]
  pub fn with_cache(backend: B, cache: Rc<SafePointSet>) -> Self {
    Self { backend, cache }
  }

  /// Backing storage backend holding durable `SYS_GC_LEASE` barriers and watermarks.
  #[inline]
  #[must_use]
  pub const fn backend(&self) -> &B {
    &self.backend
  }

  /// Local floor-hook cache synchronized from KV reads and barrier mutations.
  #[inline]
  #[must_use]
  pub const fn cache(&self) -> &Rc<SafePointSet> {
    &self.cache
  }

  /// Persists or renews one GC barrier in KV and updates the local floor-hook cache.
  pub async fn set_kv_barrier(
    &self,
    keyspace_id: u32,
    barrier_id: &str,
    barrier_ts: u64,
    ttl_s: i64,
    budget: TimeoutBudget,
  ) -> Result<u64> {
    self
      .cache
      .set_kv_barrier(
        &self.backend,
        (keyspace_id, barrier_id),
        barrier_ts,
        ttl_s,
        budget,
      )
      .await
  }

  /// Removes one GC barrier from KV and returns the merged remaining floor.
  pub async fn delete_kv_barrier(
    &self,
    keyspace_id: u32,
    barrier_id: &str,
    budget: TimeoutBudget,
  ) -> Result<Option<u64>> {
    self
      .cache
      .delete_kv_barrier(&self.backend, keyspace_id, barrier_id, budget)
      .await
  }

  /// Loads the persisted KV watermark merged with and synchronized into the local cache.
  pub async fn kv_gc_bound(&self, keyspace_id: u32, budget: TimeoutBudget) -> Result<GcBound> {
    self
      .cache
      .kv_gc_bound(&self.backend, keyspace_id, budget)
      .await
  }
}

impl<B: KvStore> SafePointPlane for KvSafePointPlane<B> {
  fn gc_bound(&self, keyspace_id: u32) -> Result<GcBound> {
    self.cache.gc_bound(keyspace_id)
  }

  fn advance_txn_safe_point(&self, keyspace_id: u32, target: u64, now: Instant) -> Result<u64> {
    self.cache.advance_txn_safe_point(keyspace_id, target, now)
  }

  fn advance_gc_safe_point(&self, keyspace_id: u32, target: u64, now: Instant) -> Result<u64> {
    self.cache.advance_gc_safe_point(keyspace_id, target, now)
  }

  fn set_barrier(
    &self,
    keyspace_id: u32,
    barrier_id: &str,
    barrier_ts: u64,
    ttl_s: i64,
    now: Instant,
  ) -> Result<u64> {
    self
      .cache
      .set_barrier(keyspace_id, barrier_id, barrier_ts, ttl_s, now)
  }

  fn delete_barrier(
    &self,
    keyspace_id: u32,
    barrier_id: &str,
    now: Instant,
  ) -> Result<Option<u64>> {
    self.cache.delete_barrier(keyspace_id, barrier_id, now)
  }
}
