//! Foyer-aligned three-state admission picker contract.

use crate::key::BlockKey;

/// Three-state decision produced by an [`AdmissionPicker`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum AdmitDecision {
  /// Block may enter the cache tier.
  Admit,
  /// Block is rejected without polluting hot entries.
  Reject,
  /// Admission pipeline is temporarily backpressured.
  Throttled {
    /// Suggested retry delay in milliseconds.
    retry_ms: u64,
  },
}

/// Hint describing expected reuse priority of a cached block.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CacheHint {
  /// One-shot scan block that should bypass admission.
  LowBypass,
  /// Ordinary point or range read block.
  Normal,
  /// High-value metadata, index, or filter block.
  MetaHigh,
}

/// Per-core `!Send` admission filter guarding cache insertion and reinsertion.
pub trait AdmissionPicker {
  /// Evaluates whether `key` of `byte_len` bytes should be admitted.
  fn admit(&self, key: BlockKey, byte_len: u32, hint: CacheHint) -> AdmitDecision;

  /// Evaluates whether an evicted block may be reinserted into the disk tier.
  fn allow_reinsert(&self, key: BlockKey, byte_len: u32) -> bool {
    let _ = (key, byte_len);
    true
  }
}
