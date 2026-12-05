//! Billing usage sink boundary shared by all engine workers and Infra collectors.

use core::future::Future;

use anydb_base::{Error, UsageSlice};

/// Consumes fixed-size per-tenant, per-database, per-role billing deltas.
///
/// The sink is a single-core shared service: many active sessions reference one
/// `Rc<UsageSink>`, so both methods take `&self`. `record_slice` reports whether
/// the ring accepted the slice so a caller can surface backpressure instead of
/// silently dropping it.
pub trait UsageSinkSpi {
  /// Accumulates one usage slice locally inside the core or channel buffer.
  ///
  /// Returns `false` when the ring is full or closed and the slice was dropped.
  fn record_slice(&self, slice: UsageSlice) -> bool;

  /// Flushes accumulated usage slices to durable storage or the Infra aggregator.
  fn flush(&self) -> impl Future<Output = Result<(), Error>>;
}
