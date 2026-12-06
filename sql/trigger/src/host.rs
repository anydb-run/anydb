//! The `!Send` services a trigger host lends to the engine.
//!
//! The engine never evaluates SQL, recomputes generated columns or knows how a
//! partition is chosen. It sequences triggers, applies dialect firing rules and
//! drives the revalidation order; every operation that needs an executor
//! arrives here as a `!Send` RPITIT future so storage I/O never blocks the
//! reactor.

use core::future::Future;

use anydb_base::TableId;
use anydb_catalog::{IndexMeta, TableMeta};

use crate::{
  error::HostFailure,
  meta::{Event, TriggerMeta},
  row::{IndexEntry, RowImage, RowView},
  spill::{TransitionSpill, TransitionTable},
};

/// Per-core executor services used by [`TriggerRunner`](crate::TriggerRunner).
///
/// Implementations are owned by one `hio` reactor and never cross a thread, so
/// the trait deliberately has no `Send + Sync` bound.
pub trait TriggerHost {
  /// Failure type of the surrounding executor.
  type Error: HostFailure;

  /// Evaluates a `WHEN (...)` predicate against the current row images.
  ///
  /// `old` is absent for `INSERT`, `new` is absent for `DELETE`.
  fn eval_when(
    &mut self,
    expr: &str,
    old: Option<&RowImage>,
    new: Option<&RowImage>,
  ) -> impl Future<Output = Result<bool, Self::Error>>;

  /// Calls a row trigger function.
  ///
  /// `meta` is the target relation descriptor; `transition` is present exactly
  /// when the trigger declared `REFERENCING OLD/NEW TABLE`. A `None` return
  /// suppresses the row for `BEFORE` and `INSTEAD OF`; it is ignored for
  /// `AFTER`.
  fn invoke_row<S: TransitionSpill>(
    &mut self,
    meta: &TableMeta,
    trigger: &TriggerMeta,
    event: Event,
    row: RowView<'_>,
    transition: Option<&TransitionTable<'_, S>>,
  ) -> impl Future<Output = Result<Option<RowImage>, Self::Error>>
  where
    S::Error: HostFailure;

  /// Calls a statement trigger function.
  fn invoke_statement<S: TransitionSpill>(
    &mut self,
    meta: &TableMeta,
    trigger: &TriggerMeta,
    event: Event,
    transition: Option<&TransitionTable<'_, S>>,
  ) -> impl Future<Output = Result<(), Self::Error>>
  where
    S::Error: HostFailure;

  /// Recomputes every generated column after a `BEFORE` rewrite.
  fn recompute_generated(
    &mut self,
    meta: &TableMeta,
    row: &mut RowImage,
  ) -> impl Future<Output = Result<(), Self::Error>>;

  /// Evaluates one serialized `CHECK` expression.
  fn check_expr(
    &mut self,
    expr_raw: &[u8],
    row: &RowImage,
  ) -> impl Future<Output = Result<bool, Self::Error>>;

  /// Builds the full key and value entry of `index` for `row`.
  ///
  /// `None` means a partial-index predicate excludes the row.
  fn index_entry(
    &mut self,
    index: &IndexMeta,
    row: &RowImage,
  ) -> impl Future<Output = Result<Option<IndexEntry>, Self::Error>>;

  /// Returns the partition `row` belongs to when routing changed.
  fn route_partition(
    &mut self,
    meta: &TableMeta,
    row: &RowImage,
  ) -> impl Future<Output = Result<Option<TableId>, Self::Error>>;

  /// Cooperative cancellation and deadline checkpoint.
  fn checkpoint(&mut self) -> impl Future<Output = Result<(), Self::Error>> {
    async { Ok(()) }
  }
}
