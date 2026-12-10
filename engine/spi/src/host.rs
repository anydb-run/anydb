//! Shared storage-host seams for deferred range destruction.

use core::{fmt::Display, future::Future};

use anydb_base::TimeoutBudget;

/// Deferred range destruction handed to the durable `SYS_GC_TASK` queue.
///
/// The host writes the task inside the same catalog transaction that detaches
/// the range, with `drop_ts = 0` and `drop_start_ts` set to the transaction
/// start; the final commit timestamp is written back after the commit.
pub trait DestroyHost {
  /// Failure raised while enqueueing one destroy request.
  type Error: Display;

  /// Enqueues one physical table range for safe-point gated destruction.
  fn enqueue_destroy(
    &mut self,
    phys_table_id: i64,
    budget: TimeoutBudget,
  ) -> impl Future<Output = Result<(), Self::Error>>;
}
