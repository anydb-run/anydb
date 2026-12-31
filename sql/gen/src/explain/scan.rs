//! Runtime scan statistics attached to `EXPLAIN (SCAN)` output.

/// Scan execution counters attached to an `EXPLAIN (SCAN)` result.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct ScanExplain {
  /// Storage scan or point-lookup requests issued.
  pub request_cnt: u64,
  /// Keys scanned.
  pub key_scanned: u64,
  /// Bytes read from storage.
  pub byte_read: u64,
  /// Cache hits.
  pub cache_hit: u64,
}

impl ScanExplain {
  /// Whether any runtime scan counter was recorded.
  pub const fn is_empty(&self) -> bool {
    self.request_cnt == 0 && self.key_scanned == 0 && self.byte_read == 0 && self.cache_hit == 0
  }
}
