//! Per-core TinyLFU admission picker adapter over `hio_cache::TinyLfuAdmit`.

use core::{fmt, num::NonZeroU8};

use hio_cache::{AdmissionPicker, AlwaysAdmit, BlockKey, CacheHint, TinyLfuAdmit};

/// Default minimum frequency count required to admit a `Normal` block.
pub const DEFAULT_MIN_ADMIT_FREQ: NonZeroU8 = NonZeroU8::MIN.saturating_add(1);

/// Per-core `!Send` TinyLFU admission filter forwarding to [`TinyLfuAdmit`].
///
/// Tracks accesses via `record_access`, rejects `LowBypass`, unconditionally
/// admits `MetaHigh` and `Meta`/`Index`/`Filter` blocks, and gates `Normal`
/// blocks behind `min_freq` + victim comparison.
pub struct TinyLfuAdmission(TinyLfuAdmit);

impl TinyLfuAdmission {
  /// Creates an admission filter sized for `expected_item_n` distinct blocks.
  #[must_use]
  pub fn new(expected_item_n: usize) -> Self {
    Self::with_min_freq(expected_item_n, DEFAULT_MIN_ADMIT_FREQ)
  }

  /// Creates an admission filter with an explicit non-zero frequency admission threshold.
  #[must_use]
  pub fn with_min_freq(expected_item_n: usize, min_freq: NonZeroU8) -> Self {
    Self(TinyLfuAdmit::new(expected_item_n).with_min_freq(min_freq.get()))
  }

  /// Fixed memory footprint of the underlying frequency sketch and doorkeeper.
  #[inline]
  #[must_use]
  pub fn memory_bytes(&self) -> usize {
    self.0.memory_bytes()
  }

  /// Clears all recorded frequencies and doorkeeper bits.
  #[inline]
  pub fn clear(&self) {
    self.0.clear();
  }
}

impl fmt::Debug for TinyLfuAdmission {
  fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
    f.debug_struct("TinyLfuAdmission")
      .field("memory_bytes", &self.memory_bytes())
      .finish()
  }
}

impl AdmissionPicker for TinyLfuAdmission {
  #[inline]
  fn record_access(&self, key: BlockKey) {
    self.0.record_access(key);
  }

  #[inline]
  fn admit(&self, key: BlockKey, byte_len: usize, hint: CacheHint) -> bool {
    self.0.admit(key, byte_len, hint)
  }

  #[inline]
  fn memory_bytes(&self) -> usize {
    self.0.memory_bytes()
  }
}

/// Static zero-vtable admission picker selecting between unconditional [`AlwaysAdmit`]
/// and constant-memory [`TinyLfuAdmission`].
#[derive(Debug)]
pub enum HybridAdmit {
  /// Admits every non-bypassed block to NVMe cache.
  Always(AlwaysAdmit),
  /// Gates normal data blocks behind [`TinyLfuAdmission`] frequency filtering.
  TinyLfu(TinyLfuAdmission),
}

impl Default for HybridAdmit {
  #[inline]
  fn default() -> Self {
    Self::Always(AlwaysAdmit)
  }
}

impl From<AlwaysAdmit> for HybridAdmit {
  #[inline]
  fn from(picker: AlwaysAdmit) -> Self {
    Self::Always(picker)
  }
}

impl From<TinyLfuAdmission> for HybridAdmit {
  #[inline]
  fn from(picker: TinyLfuAdmission) -> Self {
    Self::TinyLfu(picker)
  }
}

impl AdmissionPicker for HybridAdmit {
  #[inline]
  fn record_access(&self, key: BlockKey) {
    match self {
      Self::Always(picker) => picker.record_access(key),
      Self::TinyLfu(picker) => picker.record_access(key),
    }
  }

  #[inline]
  fn admit(&self, key: BlockKey, byte_len: usize, hint: CacheHint) -> bool {
    match self {
      Self::Always(picker) => picker.admit(key, byte_len, hint),
      Self::TinyLfu(picker) => picker.admit(key, byte_len, hint),
    }
  }

  #[inline]
  fn memory_bytes(&self) -> usize {
    match self {
      Self::Always(picker) => picker.memory_bytes(),
      Self::TinyLfu(picker) => picker.memory_bytes(),
    }
  }
}
