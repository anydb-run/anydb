//! Output projection and window request types shared by MVCC range scans.

use hlc_clock::HlcTs;

/// Output projection for MVCC version-window scans.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub enum ScanProjection {
  /// Emit each visible user key together with its value.
  Values,
  /// Emit each visible user key with an empty value so delete paths never copy values.
  Keys,
}

impl ScanProjection {
  /// Materializes one visible row under this projection.
  pub(super) fn entry(self, key: Vec<u8>, val: &[u8]) -> (Vec<u8>, Vec<u8>) {
    match self {
      Self::Values => (key, val.to_vec()),
      Self::Keys => (key, Vec::new()),
    }
  }
}

impl From<bool> for ScanProjection {
  fn from(key_only: bool) -> Self {
    if key_only { Self::Keys } else { Self::Values }
  }
}

/// Bounded MVCC version-window request against one shard.
#[derive(Clone, Copy)]
pub struct ScanWindow<'a> {
  /// Inclusive lower bound.
  pub start: &'a [u8],
  /// Exclusive upper bound (empty means unbounded).
  pub end: &'a [u8],
  /// Snapshot read timestamp.
  pub read_ts: HlcTs,
  /// Scan descending when `true`.
  pub reverse: bool,
  /// Maximum logical rows returned.
  pub limit: usize,
  /// Output projection applied to every emitted row.
  pub projection: ScanProjection,
}
