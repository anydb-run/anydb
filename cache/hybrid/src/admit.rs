//! Per-core TinyLFU admission picker filtering one-hit scans from NVMe cache.

use core::num::NonZeroU8;
use std::cell::RefCell;

use hio_cache::{AdmissionPicker, BlockKey, CacheHint};
use tinylfu::TinyLfu;

/// Default minimum frequency count required to admit a `Normal` block.
pub const DEFAULT_MIN_ADMIT_FREQ: NonZeroU8 = NonZeroU8::MIN.saturating_add(1);

/// Per-core `!Send` TinyLFU admission filter implementing [`AdmissionPicker`].
///
/// `LowBypass` blocks are always rejected without polluting the sketch,
/// `MetaHigh` blocks are recorded and admitted unconditionally, and `Normal`
/// blocks enter NVMe only after reaching `min_freq` observations.
pub struct TinyLfuAdmission {
  sketch: RefCell<TinyLfu>,
  min_freq: u8,
}

impl TinyLfuAdmission {
  /// Creates an admission filter sized for `expected_item_n` distinct blocks.
  pub fn new(expected_item_n: usize) -> Self {
    Self::with_min_freq(expected_item_n, DEFAULT_MIN_ADMIT_FREQ)
  }

  /// Creates an admission filter with an explicit non-zero frequency admission threshold.
  pub fn with_min_freq(expected_item_n: usize, min_freq: NonZeroU8) -> Self {
    Self {
      sketch: RefCell::new(TinyLfu::new(expected_item_n)),
      min_freq: min_freq.get(),
    }
  }

  /// Fixed memory footprint of the underlying frequency sketch and doorkeeper.
  #[inline]
  pub fn memory_bytes(&self) -> usize {
    self.sketch.borrow().memory_bytes()
  }

  /// Clears all recorded frequencies and doorkeeper bits.
  #[inline]
  pub fn clear(&self) {
    self.sketch.borrow_mut().clear();
  }
}

impl AdmissionPicker for TinyLfuAdmission {
  fn admit(&self, key: BlockKey, _byte_len: usize, hint: CacheHint) -> bool {
    match hint {
      CacheHint::LowBypass => false,
      CacheHint::MetaHigh => {
        self.sketch.borrow_mut().record_key(&key.encode());
        true
      }
      CacheHint::Normal => {
        let freq = self.sketch.borrow_mut().record_key(&key.encode());
        freq >= self.min_freq
      }
    }
  }
}
