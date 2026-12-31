//! Public types, zero-copy buffer wrapper, statistics, and configuration for [`super::HybridCache`].

use core::{fmt, ops::Deref};
use std::rc::Rc;

use hio_buf::AlignedBuf;
use thiserror::Error;

use crate::{policy::WritePolicy, region::DiskCacheErr};

const DEFAULT_QUEUE_MAX_ITEMS: usize = 256;
const DEFAULT_QUEUE_MAX_BYTES: usize = 16 * 1024 * 1024;

/// Zero-copy shared byte handle stored in [`super::HybridCache`].
#[derive(Clone)]
pub enum CacheBytes {
  /// Shared immutable byte slice.
  Slice(Rc<[u8]>),
  /// Shared direct-I/O aligned buffer wrapped without copying.
  Aligned(Rc<AlignedBuf>),
}

impl CacheBytes {
  /// Returns the initialized byte slice without copying.
  #[inline]
  #[must_use]
  pub fn as_slice(&self) -> &[u8] {
    match self {
      Self::Slice(rc) => rc.as_ref(),
      Self::Aligned(abuf) => abuf.as_slice(),
    }
  }

  /// Byte length of the cached block.
  #[inline]
  #[must_use]
  pub fn len(&self) -> usize {
    self.as_slice().len()
  }

  /// Returns `true` when the byte slice is empty.
  #[inline]
  #[must_use]
  pub fn is_empty(&self) -> bool {
    self.as_slice().is_empty()
  }

  /// Returns `true` when both handles point to the exact same underlying buffer allocation.
  #[inline]
  #[must_use]
  pub fn ptr_eq(a: &Self, b: &Self) -> bool {
    match (a, b) {
      (Self::Slice(x), Self::Slice(y)) => Rc::ptr_eq(x, y),
      (Self::Aligned(x), Self::Aligned(y)) => Rc::ptr_eq(x, y),
      _ => false,
    }
  }
}

impl fmt::Debug for CacheBytes {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    f.debug_tuple("CacheBytes").field(&self.len()).finish()
  }
}

impl AsRef<[u8]> for CacheBytes {
  #[inline]
  fn as_ref(&self) -> &[u8] {
    self.as_slice()
  }
}

impl Deref for CacheBytes {
  type Target = [u8];

  #[inline]
  fn deref(&self) -> &Self::Target {
    self.as_slice()
  }
}

/// Result of a unified [`super::HybridCache::put_bytes`] admission and throttling decision.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PutOutcome {
  /// Block was accepted into memory (and queued to disk immediately under `WriteThrough`).
  Admit,
  /// Block was rejected by `LowBypass` or by entry admission under `WriteThrough`.
  Reject,
  /// Direct `WriteThrough` write exceeded token-bucket bandwidth and was throttled.
  Throttled {
    /// Recommended retry delay in milliseconds computed from token deficit.
    retry_ms: u64,
  },
}

/// Static load or storage error shared across coalesced singleflight waiters.
#[derive(Debug, Error)]
pub enum HybridLoadErr {
  /// Block key or payload length failed validation.
  #[error("invalid block key")]
  InvalidKey,
  /// Block payload exceeded configured cache limit.
  #[error("block exceeds max cacheable size: {byte_len} bytes")]
  BlockTooLarge {
    /// Payload size in bytes.
    byte_len: u32,
  },
  /// Disk cache checksum verification failed.
  #[error("corrupt checksum")]
  CorruptChecksum,
  /// The loader cannot reserve additional space.
  #[error("cache disk region full")]
  RegionFull,
  /// The loader asked the caller to retry later.
  #[error("cache throttled: retry after {retry_ms} ms")]
  Throttled {
    /// Delay requested by the loader.
    retry_ms: u64,
  },
  /// Origin loader returned transient availability failure.
  #[error("origin loader unavailable: {0}")]
  OriginUnavailable(Box<str>),
  /// Underlying region cache I/O or configuration error.
  #[error("disk cache error: {0}")]
  Disk(#[from] DiskCacheErr),
  /// Other loader or internal error message.
  #[error("{0}")]
  Other(Box<str>),
}

impl Clone for HybridLoadErr {
  fn clone(&self) -> Self {
    match self {
      Self::InvalidKey => Self::InvalidKey,
      Self::BlockTooLarge { byte_len } => Self::BlockTooLarge {
        byte_len: *byte_len,
      },
      Self::CorruptChecksum => Self::CorruptChecksum,
      Self::RegionFull => Self::RegionFull,
      Self::Throttled { retry_ms } => Self::Throttled {
        retry_ms: *retry_ms,
      },
      Self::OriginUnavailable(msg) => Self::OriginUnavailable(msg.clone()),
      Self::Disk(err) => Self::Disk(err.clone_err()),
      Self::Other(msg) => Self::Other(msg.clone()),
    }
  }
}

/// Read-path hit, byte-hit, coalescing, admission, write-amplification, and tail-latency counters.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct CacheStats {
  /// Total lookup requests issued.
  pub req_cnt: u64,
  /// Total requested bytes across all lookups.
  pub req_bytes: u64,
  /// Total bytes served from memory, pending queue, or NVMe cache.
  pub hit_bytes: u64,
  /// Requests satisfied directly from `S3Fifo` memory cache (`Rc` clone).
  pub mem_hit: u64,
  /// Requests satisfied from pending async NVMe write queue before flush.
  pub queue_hit: u64,
  /// Requests satisfied from local NVMe `RegionCache` and promoted to memory.
  pub disk_hit: u64,
  /// Lookup hits observed by `BlockCache` callers (memory, queue, or disk).
  pub hits: u64,
  /// Lookup misses observed by `BlockCache` callers.
  pub misses: u64,
  /// Direct `put` or bypass rejections across admission and policy layers.
  pub admit_reject_cnt: u64,
  /// Exact byte-range fetches sent to miss loaders via `get_or_load_with`.
  pub obj_fetch: u64,
  /// Followers joining a fetch, including those that receive a load error.
  pub coalesced_join: u64,
  /// Followers served successfully by an active fetch.
  pub coalesced_hit: u64,
  /// Requests that bypassed cache insertion (`CacheHint::LowBypass`).
  pub bypass_cnt: u64,
  /// Blocks queued onto the bounded async NVMe write queue.
  pub write_queued: u64,
  /// Queued blocks flushed to NVMe `RegionCache` disk batches.
  pub write_flushed: u64,
  /// Total payload bytes written to `RegionCache`.
  pub disk_write_bytes: u64,
  /// Queued blocks or flushes that returned an I/O error.
  pub write_failed: u64,
  /// Blocks dropped because the bounded async write queue (plus in-flight) was full.
  pub write_dropped: u64,
  /// Blocks rejected by [`crate::policy::AdmissionPicker`].
  pub write_rejected: u64,
  /// Blocks skipped due to [`crate::policy::Throttle`] write bandwidth saturation.
  pub write_throttled: u64,
  /// Entries evicted from `S3Fifo` memory cache.
  pub mem_evicted: u64,
  /// Current resident bytes in `S3Fifo` memory cache.
  pub mem_byte: u64,
  /// Checksum/frame corruption detections observed in disk cache.
  pub corrupt_cnt: u64,
}

impl CacheStats {
  /// Fraction of requests satisfied from cache (`0.0..=1.0`).
  #[must_use]
  pub fn hit_rate(&self) -> f64 {
    if self.req_cnt == 0 {
      return 0.0;
    }
    let hits = self.mem_hit + self.queue_hit + self.disk_hit + self.coalesced_hit;
    hits as f64 / self.req_cnt as f64
  }

  /// Fraction of requested bytes served from cache (`0.0..=1.0`).
  #[must_use]
  pub fn byte_hit_rate(&self) -> f64 {
    if self.req_bytes == 0 {
      return 0.0;
    }
    self.hit_bytes as f64 / self.req_bytes as f64
  }

  /// Ratio of NVMe cache write bytes to requested bytes.
  #[must_use]
  pub fn write_amplification(&self) -> f64 {
    if self.req_bytes == 0 {
      return 0.0;
    }
    self.disk_write_bytes as f64 / self.req_bytes as f64
  }
}

/// Configuration for [`super::HybridCache`].
#[derive(Clone)]
pub struct HybridCfg {
  /// In-memory `S3Fifo` capacity in bytes.
  pub mem_max_byte: usize,
  /// Policy controlling when fetched blocks enter NVMe (`WriteOnEviction` by default).
  pub write_policy: WritePolicy,
  /// Bounded number of pending plus in-flight blocks in the async NVMe write queue.
  pub write_queue_max_items: usize,
  /// Bounded payload bytes queued plus in-flight in the async NVMe write queue.
  pub write_queue_max_bytes: usize,
  /// Sustained NVMe cache write rate limit in bytes/sec (`0` = unlimited).
  pub write_rate_limit_bps: u64,
  /// Token-bucket burst allowance in bytes (`0` defaults to `write_rate_limit_bps`).
  pub write_burst_byte: u64,
}

impl HybridCfg {
  /// Creates a hybrid cache configuration with Foyer-aligned defaults.
  #[must_use]
  pub fn new(mem_max_byte: usize) -> Self {
    Self {
      mem_max_byte,
      write_policy: WritePolicy::WriteOnEviction,
      write_queue_max_items: DEFAULT_QUEUE_MAX_ITEMS,
      write_queue_max_bytes: DEFAULT_QUEUE_MAX_BYTES,
      write_rate_limit_bps: 0,
      write_burst_byte: 0,
    }
  }

  /// Sets NVMe write policy (`WriteOnEviction` vs `WriteThrough`).
  #[must_use]
  pub fn with_write_policy(mut self, policy: WritePolicy) -> Self {
    self.write_policy = policy;
    self
  }

  /// Sets bounded async write queue capacities (`items`, `bytes`).
  #[must_use]
  pub fn with_write_queue_bounds(mut self, max_items: usize, max_bytes: usize) -> Self {
    self.write_queue_max_items = max_items;
    self.write_queue_max_bytes = max_bytes;
    self
  }

  /// Sets NVMe cache write bandwidth throttle (`bytes_per_sec`, `burst_byte`).
  #[must_use]
  pub fn with_write_throttle(mut self, bytes_per_sec: u64, burst_byte: u64) -> Self {
    self.write_rate_limit_bps = bytes_per_sec;
    self.write_burst_byte = burst_byte;
    self
  }
}
