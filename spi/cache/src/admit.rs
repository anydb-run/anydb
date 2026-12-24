//! Cache admission decision and priority hint types.

/// Three-state decision returned by cache insertion.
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
