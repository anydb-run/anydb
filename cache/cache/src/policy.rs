//! Hybrid cache hints, write policies, NVMe admission pickers, and bandwidth throttling.

use core::{cell::RefCell, fmt};
use std::rc::Rc;

use ihash::hash64;
use tinylfu::TinyLfu;

use crate::key::{BlockKey, BlockKind};

/// Per-request caching priority hint aligned with `foyer` hints.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
#[repr(u8)]
pub enum CacheHint {
  /// Bypass cache insertion on miss (e.g. cold range scans) without polluting hot entries.
  LowBypass = 0,
  /// Default caching behavior across both memory and NVMe tiers.
  #[default]
  Normal = 1,
  /// High-priority metadata/index/filter block: promoted immediately in S3-FIFO and
  /// prioritized during NVMe admission.
  MetaHigh = 2,
}

/// Strategy controlling when blocks loaded on cache misses reach NVMe `RegionCache`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum WritePolicy {
  /// Queue entries evicted from `S3Fifo` onto the bounded async NVMe write queue (Foyer default).
  ///
  /// Avoids read-path NVMe write amplification and keeps sequential scans from thrashing flash.
  #[default]
  WriteOnEviction,
  /// Enqueue newly fetched blocks immediately onto the bounded async NVMe write queue
  /// without blocking the read path.
  WriteThrough,
}

/// Policy deciding whether a candidate block should be written to NVMe cache.
pub trait AdmissionPicker {
  /// Records every cache access (hits and misses) for frequency-based policies.
  fn record_access(&self, _key: BlockKey) {}

  /// Returns `true` when `key` of `byte_len` with `hint` should enter the NVMe write queue.
  fn admit(&self, key: BlockKey, byte_len: usize, hint: CacheHint) -> bool;

  /// Heap bytes consumed by the admission state (`0` for stateless pickers).
  fn memory_bytes(&self) -> usize {
    0
  }
}

impl<T: AdmissionPicker + ?Sized> AdmissionPicker for Rc<T> {
  #[inline]
  fn record_access(&self, key: BlockKey) {
    (**self).record_access(key);
  }

  #[inline]
  fn admit(&self, key: BlockKey, byte_len: usize, hint: CacheHint) -> bool {
    (**self).admit(key, byte_len, hint)
  }

  #[inline]
  fn memory_bytes(&self) -> usize {
    (**self).memory_bytes()
  }
}

/// Admits every non-bypassed block to NVMe cache.
#[derive(Debug, Clone, Copy, Default)]
pub struct AlwaysAdmit;

impl AdmissionPicker for AlwaysAdmit {
  #[inline]
  fn admit(&self, _key: BlockKey, _byte_len: usize, hint: CacheHint) -> bool {
    hint != CacheHint::LowBypass
  }
}

/// Rejects every NVMe write (memory-only tier mode).
#[derive(Debug, Clone, Copy, Default)]
pub struct RejectAllAdmit;

impl AdmissionPicker for RejectAllAdmit {
  #[inline]
  fn admit(&self, _key: BlockKey, _byte_len: usize, _hint: CacheHint) -> bool {
    false
  }
}

/// Re-exported byte bandwidth throttle shared through `hio_ctrl::ByteThrottle`.
pub use hio_ctrl::ByteThrottle as Throttle;

/// Constant-memory TinyLFU NVMe admission picker backed by `tinylfu::TinyLfu`.
///
/// Tracks all cache accesses using a 4-bit Count-Min Sketch plus Doorkeeper
/// filter with `fearless_simd` halving resets to block one-hit sequential scans.
pub struct TinyLfuAdmit {
  inner: RefCell<TinyLfu>,
  min_freq: u8,
}

impl TinyLfuAdmit {
  /// Default minimum estimated frequency required for normal data admission.
  pub const DEFAULT_MIN_FREQ: u8 = 2;

  /// Creates a TinyLFU admission filter sized for `expected_item_n` hot blocks.
  #[must_use]
  pub fn new(expected_item_n: usize) -> Self {
    // Keep at least a 1024-wide 4-bit sketch (2 KiB) and 16x Doorkeeper (2 KiB)
    // so cold sequential scans cannot saturate the filter and bypass admission.
    let sketch_width = expected_item_n.max(1024).next_power_of_two();
    let doorkeeper_bits = sketch_width.saturating_mul(16);
    let reset_every = (sketch_width as u64).saturating_mul(10);
    Self {
      inner: RefCell::new(TinyLfu::with_params(
        sketch_width,
        doorkeeper_bits,
        reset_every,
      )),
      min_freq: Self::DEFAULT_MIN_FREQ,
    }
  }

  /// Constant heap memory occupied by the sketch and Doorkeeper buffers.
  #[must_use]
  pub fn memory_bytes(&self) -> usize {
    self.inner.borrow().memory_bytes()
  }

  /// Clears all recorded frequencies and doorkeeper bits.
  pub fn clear(&self) {
    self.inner.borrow_mut().clear();
  }
}

impl fmt::Debug for TinyLfuAdmit {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    f.debug_struct("TinyLfuAdmit")
      .field("min_freq", &self.min_freq)
      .field("memory_bytes", &self.memory_bytes())
      .finish()
  }
}

impl AdmissionPicker for TinyLfuAdmit {
  fn record_access(&self, key: BlockKey) {
    self.inner.borrow_mut().record_hash(hash64(&key.encode()));
  }

  fn admit(&self, key: BlockKey, _byte_len: usize, hint: CacheHint) -> bool {
    if hint == CacheHint::LowBypass {
      return false;
    }
    if hint == CacheHint::MetaHigh
      || matches!(
        key.block_kind,
        BlockKind::Meta | BlockKind::Index | BlockKind::Filter
      )
    {
      return true;
    }
    self.inner.borrow().estimate_hash(hash64(&key.encode())) >= self.min_freq
  }

  fn memory_bytes(&self) -> usize {
    self.inner.borrow().memory_bytes()
  }
}
