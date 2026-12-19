//! Shared scan request state at the region request layer.

use super::{SCAN_REQ_ROW_MAX, is_message_too_large, scan_response_too_large};
use crate::error::{KvError, KvResult};

/// Row cap adjustment shared by ascending and descending region scans.
///
/// One region scan request that exceeds the transport message limit shrinks
/// the next request row cap by half. The state persists across retries and
/// regions of one scan, and only an oversized-response error moves it.
pub(super) struct ScanOversize {
  /// Largest row count issued by the next region scan request.
  row_cap: u32,
}

impl ScanOversize {
  /// Starts with the fixed per-request row batch.
  pub(super) const fn new() -> Self {
    Self {
      row_cap: SCAN_REQ_ROW_MAX,
    }
  }

  /// Applies the current row cap to a computed request limit.
  pub(super) const fn capped(&self, limit: u32) -> u32 {
    if limit < self.row_cap {
      limit
    } else {
      self.row_cap
    }
  }

  /// Applies one request failure and reports whether to retry with the new cap.
  ///
  /// A non-oversized error leaves the state untouched and returns `false`.
  /// An oversized response at one row becomes the explicit failure contract.
  pub(super) fn retry(&mut self, error: &KvError, issued_limit: u32) -> KvResult<bool> {
    if !is_message_too_large(error) {
      return Ok(false);
    }
    if issued_limit <= 1 {
      return Err(scan_response_too_large());
    }
    self.row_cap = (issued_limit / 2).max(1);
    Ok(true)
  }
}
