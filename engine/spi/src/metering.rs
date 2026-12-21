//! Billing usage sink boundary shared by all engine workers and Infra collectors.

use core::future::Future;

use anydb_base::Error;

/// Flushes accumulated raw usage deltas to durable storage or the Infra
/// aggregator.
///
/// The sink is a single-core shared service: many active sessions reference one
/// `Rc<UsageSink>`, so the method takes `&self`.
pub trait UsageSinkSpi {
  /// Flushes accumulated raw usage deltas to durable storage or the Infra
  /// aggregator.
  fn flush(&self) -> impl Future<Output = Result<(), Error>>;
}
