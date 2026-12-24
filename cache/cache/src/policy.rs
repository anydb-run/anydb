//! Hybrid cache hints, write policies, NVMe admission pickers, and bandwidth throttling.

use core::cell::{Cell, RefCell};
use std::{rc::Rc, time::Instant};

use ihash::hash64;
use tinylfu::TinyLfu;

use crate::key::{BlockKey, BlockKind};

/// Per-request caching priority hint aligned with `foyer` hints.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum CacheHint {
  /// Default caching behavior across both memory and NVMe tiers.
  #[default]
  Normal,
  /// Bypass cache insertion on miss (e.g. cold range scans) without polluting hot entries.
  LowBypass,
  /// High-priority metadata/index/filter block: promoted immediately in S3-FIFO and
  /// prioritized during NVMe admission.
  MetaHigh,
}

/// Strategy controlling when blocks loaded from `RangeLoader` reach NVMe `RegionCache`.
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

  /// Victim-aware admission hook for policies comparing candidate against an eviction victim.
  fn admit_with_victim(
    &self,
    key: BlockKey,
    _victim: Option<BlockKey>,
    byte_len: usize,
    hint: CacheHint,
  ) -> bool {
    self.admit(key, byte_len, hint)
  }

  /// Maximum observed reset/halving tail latency in nanoseconds (`0` when unsupported).
  fn reset_max_ns(&self) -> u64 {
    0
  }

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
  fn admit_with_victim(
    &self,
    key: BlockKey,
    victim: Option<BlockKey>,
    byte_len: usize,
    hint: CacheHint,
  ) -> bool {
    (**self).admit_with_victim(key, victim, byte_len, hint)
  }

  #[inline]
  fn reset_max_ns(&self) -> u64 {
    (**self).reset_max_ns()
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

/// Probabilistic NVMe admission picker that always admits metadata blocks.
///
/// `rate_bps` is expressed in basis points (`0..=10_000`), where `10_000` admits
/// 100% of blocks and `0` admits only `MetaHigh` / non-data metadata blocks.
#[derive(Debug, Clone, Copy)]
pub struct ProbabilisticAdmit {
  rate_bps: u32,
}

impl ProbabilisticAdmit {
  /// Basis points representing 100% admission.
  pub const FULL_BPS: u32 = 10_000;

  /// Creates a picker admitting `rate_bps / 10_000` of normal data blocks.
  #[inline]
  #[must_use]
  pub const fn new(rate_bps: u32) -> Self {
    Self {
      rate_bps: if rate_bps > Self::FULL_BPS {
        Self::FULL_BPS
      } else {
        rate_bps
      },
    }
  }

  /// Configured data admission rate in basis points.
  #[inline]
  #[must_use]
  pub const fn rate_bps(self) -> u32 {
    self.rate_bps
  }
}

impl AdmissionPicker for ProbabilisticAdmit {
  #[inline]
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
    if self.rate_bps >= Self::FULL_BPS {
      return true;
    }
    if self.rate_bps == 0 {
      return false;
    }
    fastrand::u32(0..Self::FULL_BPS) < self.rate_bps
  }
}

/// Integer fixed-point token-bucket bandwidth throttle for NVMe cache writes.
///
/// A zero `bytes_per_sec` disables throttling cleanly without checking clocks.
#[derive(Debug)]
pub struct Throttle {
  bytes_per_sec: u64,
  burst_byte: u64,
  tokens: Cell<u64>,
  rem_scaled: Cell<u128>,
  last_ns: Cell<u64>,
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
      tokens: Cell::new(cap),
      rem_scaled: Cell::new(0),
      last_ns: Cell::new(0),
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
    if self.bytes_per_sec == 0 {
      return true;
    }
    let need = byte_len as u64;
    if need > self.burst_byte {
      return false;
    }
    let prev = self.last_ns.get();
    if prev == 0 {
      self.last_ns.set(now_ns);
    } else if now_ns > prev {
      let elapsed_ns = u128::from(now_ns - prev);
      self.last_ns.set(now_ns);
      let scaled = elapsed_ns
        .saturating_mul(u128::from(self.bytes_per_sec))
        .saturating_add(self.rem_scaled.get());
      let added = (scaled / 1_000_000_000) as u64;
      self.rem_scaled.set(scaled % 1_000_000_000);
      let cur = self.tokens.get().saturating_add(added).min(self.burst_byte);
      self.tokens.set(cur);
    }
    let cur = self.tokens.get();
    if cur < need {
      return false;
    }
    self.tokens.set(cur - need);
    true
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
  sample_cnt: Cell<u64>,
  reset_every: u64,
  reset_max_ns: Cell<u64>,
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
      sample_cnt: Cell::new(0),
      reset_every,
      reset_max_ns: Cell::new(0),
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

  /// Maximum observed halving reset latency in nanoseconds.
  #[must_use]
  pub fn reset_max_ns(&self) -> u64 {
    self.reset_max_ns.get()
  }

  /// Clears all recorded frequencies, doorkeeper bits, and sample counters.
  pub fn clear(&self) {
    self.inner.borrow_mut().clear();
    self.sample_cnt.set(0);
    self.reset_max_ns.set(0);
  }
}

impl AdmissionPicker for TinyLfuAdmit {
  fn record_access(&self, key: BlockKey) {
    let h = hash64(&key.encode());
    let next_sample = self.sample_cnt.get().saturating_add(1);
    let may_reset = next_sample >= self.reset_every;
    if may_reset {
      let start = Instant::now();
      let _ = self.inner.borrow_mut().record_hash(h);
      let elapsed = u64::try_from(start.elapsed().as_nanos()).unwrap_or(u64::MAX);
      if elapsed > self.reset_max_ns.get() {
        self.reset_max_ns.set(elapsed);
      }
      self.sample_cnt.set(next_sample / 2);
    } else {
      let _ = self.inner.borrow_mut().record_hash(h);
      self.sample_cnt.set(next_sample);
    }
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

  fn admit_with_victim(
    &self,
    key: BlockKey,
    victim: Option<BlockKey>,
    byte_len: usize,
    hint: CacheHint,
  ) -> bool {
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
    let Some(vic) = victim else {
      return self.admit(key, byte_len, hint);
    };
    let cand_h = hash64(&key.encode());
    let vic_h = hash64(&vic.encode());
    let tlfu = self.inner.borrow();
    tlfu.admit_hash(cand_h, vic_h)
      && (self.min_freq <= 1 || tlfu.estimate_hash(cand_h) >= self.min_freq)
  }

  fn reset_max_ns(&self) -> u64 {
    self.reset_max_ns.get()
  }

  fn memory_bytes(&self) -> usize {
    self.inner.borrow().memory_bytes()
  }
}
