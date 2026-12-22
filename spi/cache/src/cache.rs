//! Unidirectional per-core block cache and origin loader contracts.

use core::future::Future;

use hio_buf::AlignedBuf;

use crate::{
  admit::{AdmitDecision, CacheHint},
  error::CacheResult,
  key::BlockKey,
};

/// Snapshot of block cache hit, miss, sizing, and fault counters.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct CacheStat {
  /// Total cache hits served from memory or disk tier.
  pub hits: u64,
  /// Total cache misses observed.
  pub misses: u64,
  /// Current resident bytes in the memory tier.
  pub mem_byte: u64,
  /// Current resident bytes in the disk tier.
  pub disk_byte: u64,
  /// Total writes rejected by admission policy.
  pub admit_reject_cnt: u64,
  /// Total writes throttled due to backpressure.
  pub throttle_cnt: u64,
  /// Total blocks evicted from memory or disk tier.
  pub evict_cnt: u64,
  /// Total blocks rejected due to checksum corruption.
  pub corrupt_cnt: u64,
  /// Total follower requests coalesced onto an in-flight leader load.
  pub singleflight_join_cnt: u64,
}

/// Per-core `!Send` hybrid block cache contract.
///
/// Data flows unidirectionally from memory to pipe to disk without exposing a
/// reverse handle back into the memory tier.
pub trait BlockCache {
  /// Fetches `key` into an owned byte buffer if present.
  fn get(&self, key: BlockKey) -> impl Future<Output = CacheResult<Option<Vec<u8>>>>;

  /// Fetches `key` into a direct-I/O aligned buffer if present.
  fn get_aligned(&self, key: BlockKey) -> impl Future<Output = CacheResult<Option<AlignedBuf>>>;

  /// Inserts `data` for `key` under `hint`, returning the admission decision.
  fn put(
    &self,
    key: BlockKey,
    data: &[u8],
    hint: CacheHint,
  ) -> impl Future<Output = CacheResult<AdmitDecision>>;

  /// Inserts an aligned buffer for `key` under `hint`, returning the admission decision.
  fn put_aligned(
    &self,
    key: BlockKey,
    data: AlignedBuf,
    hint: CacheHint,
  ) -> impl Future<Output = CacheResult<AdmitDecision>>;

  /// Removes `key` from all tiers, returning whether an entry was present.
  fn invalidate(&self, key: BlockKey) -> impl Future<Output = CacheResult<bool>>;

  /// Returns a point-in-time snapshot of cache counters.
  fn stat(&self) -> CacheStat;
}

/// Origin loader invoked on a cache miss to fetch one exact SST block.
pub trait BlockLoader {
  /// Loads the raw aligned bytes addressed by `key`.
  fn load(&self, key: BlockKey) -> impl Future<Output = CacheResult<AlignedBuf>>;
}
