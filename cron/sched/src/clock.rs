//! Scheduler wall-clock reads backed by the executor clock.
//!
//! Job rows, run rows, and leases all stamp Unix epoch milliseconds, so they
//! share the reactor's cached wall clock. Freezing or advancing that clock makes
//! scheduler timestamps deterministic. Outside an executor context there is no
//! wall clock to share, so callers get an error instead of a host clock read.

use anydb_spi_cron::{CronErr, CronResult};

/// Reads Unix epoch milliseconds from the executor wall clock.
///
/// # Errors
///
/// Returns [`CronErr::Store`] when no executor context is entered.
#[inline]
pub(crate) fn now_ms() -> CronResult<u64> {
  hio_exec::try_wall_clock_ms()
    .map_err(|_| CronErr::Store(Box::from("hio runtime wall clock unavailable")))
}
