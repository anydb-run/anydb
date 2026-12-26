//! Hybrid cache hints, write policies, NVMe admission pickers, and bandwidth throttling.

use core::{
  cell::{Cell, RefCell},
  fmt,
};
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

/// Integer fixed-point token-bucket bandwidth throttle for NVMe cache writes.
///
/// A zero `bytes_per_sec` disables throttling cleanly without checking clocks.
/// Requests exceeding `burst_byte` may execute once on a full bucket by carrying
/// bounded negative token debt paid back at `bytes_per_sec`.
#[derive(Debug)]
pub struct Throttle {
  bytes_per_sec: u64,
  burst_byte: u64,
  tokens: Cell<i128>,
  rem_scaled: Cell<u128>,
  last_ns: Cell<Option<u64>>,
}

impl Throttle {
  /// Creates an unlimited throttle.
  #[inline]
  #[must_use]
  pub const fn unlimited() -> Self {
    Self::new(0, 0)
  }

  /// Creates a throttle allowing `bytes_per_sec` sustained and `burst_byte` peak burst.
  #[inline]
  #[must_use]
  pub const fn new(bytes_per_sec: u64, burst_byte: u64) -> Self {
    let cap = if burst_byte == 0 {
      bytes_per_sec
    } else {
      burst_byte
    };
    Self {
      bytes_per_sec,
      burst_byte: cap,
      tokens: Cell::new(cap as i128),
      rem_scaled: Cell::new(0),
      last_ns: Cell::new(None),
    }
  }

  /// Configured sustained write bandwidth limit (`0` = unlimited).
  #[inline]
  #[must_use]
  pub const fn bytes_per_sec(&self) -> u64 {
    self.bytes_per_sec
  }

  /// Attempts to consume `byte_len` tokens at monotonic `now_ns`.
  #[inline]
  pub fn try_consume(&self, byte_len: usize, now_ns: u64) -> bool {
    self.try_consume_or_retry_ms(byte_len, now_ns).is_none()
  }

  /// Attempts to consume `byte_len` tokens at `now_ns`, returning `Some(retry_ms)`
  /// computed from the exact token deficit when throttled.
  #[inline]
  pub fn try_consume_or_retry_ms(&self, byte_len: usize, now_ns: u64) -> Option<u64> {
    if self.bytes_per_sec == 0 {
      return None;
    }
    let cap = i128::from(self.burst_byte);
    let need = i128::try_from(byte_len).unwrap_or(i128::MAX);
    match self.last_ns.get() {
      None => self.last_ns.set(Some(now_ns)),
      Some(prev) if now_ns > prev => {
        let elapsed_ns = u128::from(now_ns - prev);
        self.last_ns.set(Some(now_ns));
        let scaled = elapsed_ns
          .saturating_mul(u128::from(self.bytes_per_sec))
          .saturating_add(self.rem_scaled.get());
        let added = i128::try_from(scaled / 1_000_000_000).unwrap_or(i128::MAX);
        self.rem_scaled.set(scaled % 1_000_000_000);
        let cur = self.tokens.get().saturating_add(added).min(cap);
        self.tokens.set(cur);
      }
      Some(_) => {}
    }
    let cur = self.tokens.get();
    let target = if need > cap { cap } else { need };
    if cur >= target {
      self.tokens.set(cur.saturating_sub(need));
      return None;
    }
    let deficit = u128::try_from(target - cur).unwrap_or(u128::MAX);
    let retry_ms = u64::try_from(
      deficit
        .saturating_mul(1000)
        .div_ceil(u128::from(self.bytes_per_sec)),
    )
    .unwrap_or(u64::MAX)
    .max(1);
    Some(retry_ms)
  }
}

impl Default for Throttle {
  #[inline]
  fn default() -> Self {
    Self::unlimited()
  }
}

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

  /// Overrides the minimum frequency threshold when no victim key is available.
  #[must_use]
  pub fn with_min_freq(mut self, min_freq: u8) -> Self {
    self.min_freq = min_freq;
    self
  }

  /// Current estimated access frequency (`0..=15`) for `key`.
  #[must_use]
  pub fn estimate(&self, key: BlockKey) -> u8 {
    self.inner.borrow().estimate_hash(hash64(&key.encode()))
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
