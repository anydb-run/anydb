//! Unidirectional per-core block cache and origin loader contracts.

use core::{future::Future, ops::Deref};
use std::rc::Rc;

use hio_buf::AlignedBuf;

use crate::{
  admit::{AdmitDecision, CacheHint},
  error::CacheResult,
  key::BlockKey,
};

/// Snapshot of block cache hit, miss, sizing, and fault counters.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct CacheStat {
  /// Total hits, including followers served by a successful shared load.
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

/// Shared or direct-I/O aligned payload transferred between [`BlockLoader`] and [`BlockCache`].
#[derive(Debug)]
pub enum CachePayload {
  /// Shared immutable byte slice without `io_align` (4096 B) padding.
  Slice(Rc<[u8]>),
  /// Direct-I/O aligned buffer transferred without copying.
  Aligned(AlignedBuf),
}

impl CachePayload {
  /// Returns the initialized byte slice without copying.
  #[inline]
  #[must_use]
  pub fn as_slice(&self) -> &[u8] {
    match self {
      Self::Slice(rc) => rc.as_ref(),
      Self::Aligned(abuf) => abuf.as_slice(),
    }
  }

  /// Byte length of the payload.
  #[inline]
  #[must_use]
  pub fn len(&self) -> usize {
    self.as_slice().len()
  }

  /// Returns `true` when the payload is empty.
  #[inline]
  #[must_use]
  pub fn is_empty(&self) -> bool {
    self.as_slice().is_empty()
  }
}

impl AsRef<[u8]> for CachePayload {
  #[inline]
  fn as_ref(&self) -> &[u8] {
    self.as_slice()
  }
}

impl Deref for CachePayload {
  type Target = [u8];

  #[inline]
  fn deref(&self) -> &Self::Target {
    self.as_slice()
  }
}

/// Per-core `!Send` hybrid block cache contract.
///
/// Data flows unidirectionally from memory to pipe to disk without exposing a
/// reverse handle back into the memory tier.
pub trait BlockCache {
  /// Shared borrowed block handle returned by hits and coalesced loads.
  type Block: AsRef<[u8]> + Deref<Target = [u8]> + Clone;

  /// Fetches `key` without copying when resident in memory or disk tier.
  fn get(&self, key: BlockKey) -> impl Future<Output = CacheResult<Option<Self::Block>>>;

  /// Fetches `key` or coalesces concurrent misses onto a single `loader` call.
  /// Every participant receives the same load error and payload. Failures are not cached.
  fn get_or_load<L: BlockLoader>(
    &self,
    key: BlockKey,
    loader: &L,
    hint: CacheHint,
  ) -> impl Future<Output = CacheResult<Self::Block>>;

  /// Inserts an aligned buffer for `key` under `hint`, returning the admission decision.
  fn put(&self, key: BlockKey, data: AlignedBuf, hint: CacheHint) -> CacheResult<AdmitDecision>;

  /// Inserts an immutable byte slice for `key` without forcing `io_align` (4096 B) padding.
  ///
  /// Implementations backed by [`AlignedBuf`] default to allocating an aligned copy via [`Self::put`].
  fn put_slice(&self, key: BlockKey, data: &[u8], hint: CacheHint) -> CacheResult<AdmitDecision> {
    self.put(key, AlignedBuf::from_slice(data), hint)
  }

  /// Removes `key` from all tiers and prevents pre-existing in-flight fills from publishing.
  fn invalidate(&self, key: BlockKey) -> CacheResult<bool>;

  /// Returns a point-in-time snapshot of cache counters.
  fn stat(&self) -> CacheStat;
}

/// Origin loader invoked on a cache miss to fetch one exact SST block.
pub trait BlockLoader {
  /// Loads `key` as a [`CachePayload`], allowing unaligned shared-slice caches
  /// to avoid `io_align` (4096 B) alignment copies.
  fn load_payload(&self, key: BlockKey) -> impl Future<Output = CacheResult<CachePayload>>;
}
