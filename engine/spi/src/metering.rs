//! Billing usage sink boundary shared by all engine workers and Infra collectors.

use core::future::Future;

use anydb_base::{Error, UsageSlice};

/// Consumes fixed-size per-tenant, per-database, per-role billing deltas.
pub trait UsageSinkSpi {
  /// Accumulates one usage slice locally inside the core or channel buffer.
  fn record_slice(&mut self, slice: UsageSlice);

  /// Flushes accumulated usage slices to durable storage or the Infra aggregator.
  fn flush(&mut self) -> impl Future<Output = Result<(), Error>>;
}
