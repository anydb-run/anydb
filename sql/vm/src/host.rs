use anydb_base::OwnedDatum;

use crate::Result;

/// Forward-only row stream opened by [`RoutineHostSpi`].
pub trait RoutineCursorSpi {
  /// Returns the next row, or `None` once the result set is exhausted.
  fn next_row(&mut self) -> Result<Option<Vec<OwnedDatum>>>;
}

/// Static host contract implemented by each procedural language runtime.
///
/// The VM owns variable scope, loop control and exception dispatch. Everything
/// that touches storage, transactions or SQL execution stays on the host, so
/// the same bytecode can serve PL/pgSQL, MariaDB PSM and Oracle PL/SQL without
/// depending on `db/*` or `pg/*`.
pub trait RoutineHostSpi {
  /// Cursor type opened by this host.
  type Cursor: RoutineCursorSpi;

  /// Executes one SQL statement and returns the affected row count.
  fn exec_sql(&mut self, sql: &str, arg_li: &[OwnedDatum]) -> Result<u64>;

  /// Opens a forward-only cursor over a query.
  fn open_cursor(&mut self, sql: &str, arg_li: &[OwnedDatum]) -> Result<Self::Cursor>;

  /// Releases a cursor that the routine closed explicitly.
  fn close_cursor(&mut self, cursor: Self::Cursor) -> Result<()>;
}
