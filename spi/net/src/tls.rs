//! Single-core TLS context snapshot and hot-reload watcher SPI.
//!
//! Aligned with Dragonfly's `ApplyTlsCtx` design: each core observes an immutable
//! versioned snapshot and swaps contexts without cross-core locks.

use core::future::Future;

use crate::error::NetResult;

/// Immutable TLS configuration snapshot published on a per-core reload watcher.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TlsSnapshot {
  /// Monotonic certificate reload version.
  pub ver: u64,
  /// Leaf certificate bytes encoded in DER format.
  pub cert_der: Box<[u8]>,
  /// Negotiable ALPN protocol identifiers in preference order.
  pub alpn_li: Box<[Box<str>]>,
}

/// Single-core watcher observing atomic TLS certificate and ALPN reloads.
pub trait TlsReloadWatcher {
  /// Returns the latest available TLS snapshot, or `None` before initial load.
  fn current(&self) -> Option<TlsSnapshot>;

  /// Waits until a snapshot with version strictly greater than `after_ver` is published.
  fn wait_changed(&self, after_ver: u64) -> impl Future<Output = NetResult<TlsSnapshot>>;
}
