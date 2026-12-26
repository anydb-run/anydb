//! Per-core TinyLFU admission picker re-exports over `hio_cache::TinyLfuAdmit`.

use core::num::NonZeroU8;

pub use hio_cache::TinyLfuAdmit;
use hio_cache::{AdmissionPicker, AlwaysAdmit, BlockKey, CacheHint};

/// Default minimum frequency count required to admit a `Normal` block.
pub const DEFAULT_MIN_ADMIT_FREQ: NonZeroU8 = NonZeroU8::MIN.saturating_add(1);

/// Compatibility alias to [`TinyLfuAdmit`] retained until Stage C Cargo-window removal.
pub type TinyLfuAdmission = TinyLfuAdmit;

/// Static zero-vtable admission picker selecting between unconditional [`AlwaysAdmit`]
/// and constant-memory [`TinyLfuAdmit`].
#[derive(Debug)]
pub enum HybridAdmit {
  /// Admits every non-bypassed block to NVMe cache.
  Always(AlwaysAdmit),
  /// Gates normal data blocks behind [`TinyLfuAdmit`] frequency filtering.
  TinyLfu(TinyLfuAdmit),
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

impl From<TinyLfuAdmit> for HybridAdmit {
  #[inline]
  fn from(picker: TinyLfuAdmit) -> Self {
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
