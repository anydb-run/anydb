use core::future::Future;

use anydb_base::OwnedDatum;

use crate::Result;

/// Forward-only row stream opened by [`RoutineHostSpi`].
///
/// The method is `!Send` RPITIT so a TiKV scan can stay on the owning `hio`
/// reactor instead of blocking it or buffering the whole result set.
pub trait RoutineCursorSpi {
  /// Returns the next row, or `None` once the result set is exhausted.
  fn next_row(&mut self) -> impl Future<Output = Result<Option<Vec<OwnedDatum>>>>;
}

/// Static host contract implemented by each procedural language runtime.
///
/// Every method that touches storage is `!Send` RPITIT. The VM owns variable
/// scope, loop control and exception dispatch, so the same interpreter serves
/// PL/pgSQL, MariaDB PSM and Oracle PL/SQL without naming any `db/*` type.
pub trait RoutineHostSpi {
  /// Cursor type opened by this host.
  type Cursor: RoutineCursorSpi;

  /// Executes one SQL statement and returns the affected row count.
  fn exec_sql(&mut self, sql: &str, arg_li: &[OwnedDatum]) -> impl Future<Output = Result<u64>>;

  /// Opens a forward-only cursor over a query.
  fn open_cursor(
    &mut self,
    sql: &str,
    arg_li: &[OwnedDatum],
  ) -> impl Future<Output = Result<Self::Cursor>>;

  /// Releases a cursor that the routine closed explicitly.
  fn close_cursor(&mut self, cursor: Self::Cursor) -> impl Future<Output = Result<()>>;

  /// Opens a subtransaction savepoint before entering a block with handlers.
  fn push_savepoint(&mut self) -> impl Future<Output = Result<()>>;

  /// Commits the innermost savepoint after the block exits normally.
  fn release_savepoint(&mut self) -> impl Future<Output = Result<()>>;

  /// Rolls the innermost savepoint back before a handler runs.
  fn rollback_savepoint(&mut self) -> impl Future<Output = Result<()>>;

  /// Number of savepoints currently open; used to assert the VM balance.
  fn savepoint_depth(&self) -> usize;

  /// Commits the procedure's non-atomic transaction, if it owns one.
  fn commit(&mut self) -> impl Future<Output = Result<()>>;

  /// Rolls the procedure's non-atomic transaction back.
  fn rollback(&mut self) -> impl Future<Output = Result<()>>;

  /// Cooperative checkpoint invoked at every statement and loop back-edge.
  ///
  /// A host checks its `AbortToken`, statement deadline and instruction budget
  /// here and may yield to the `hio` scheduler.
  fn checkpoint(&mut self) -> impl Future<Output = Result<()>>;
}
