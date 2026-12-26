use core::future::Future;

use anydb_base::OwnedDatum;
use hipstr::LocalHipStr;

use crate::{Result, diagnostic::Diagnostic, expr::HostOp};

/// Forward-only row stream opened by [`RoutineHostSpi`].
///
/// The method is `!Send` RPITIT so a storage scan can stay on the owning `hio`
/// reactor instead of blocking it or buffering the whole result set.
pub trait RoutineCursorSpi {
  /// Column names of the result set, in order.
  fn col_name_li(&self) -> &[LocalHipStr<'static>];

  /// Returns the next row, or `None` once the result set is exhausted.
  fn next_row(&mut self) -> impl Future<Output = Result<Option<Vec<OwnedDatum>>>>;

  /// Rows fetched so far.
  fn row_count(&self) -> u64;
}

/// Static host contract implemented by each procedural language runtime.
///
/// Every method that touches storage is `!Send` RPITIT. The VM owns variable
/// scope, loop control and exception dispatch, so the same interpreter serves
/// PL/pgSQL, MariaDB PSM and Oracle PL/SQL without naming any `db/*` type.
pub trait RoutineHostSpi {
  /// Cursor type opened by this host.
  type Cursor: RoutineCursorSpi;

  /// Prepared statement handle owned by this host.
  type Plan: Copy;

  /// Parses and plans one statement without executing it.
  fn prepare(
    &mut self,
    sql: &str,
    arg_li: &[OwnedDatum],
  ) -> impl Future<Output = Result<Self::Plan>>;

  /// Executes one prepared statement and returns the affected row count.
  fn exec_plan(
    &mut self,
    plan: &Self::Plan,
    arg_li: &[OwnedDatum],
  ) -> impl Future<Output = Result<u64>>;

  /// Executes one prepared statement and opens a cursor over its rows.
  fn open_cursor_plan(
    &mut self,
    plan: Self::Plan,
    arg_li: &[OwnedDatum],
  ) -> impl Future<Output = Result<Self::Cursor>>;

  /// Returns whether a handle returned by [`Self::prepare`] is still cached
  /// and valid for execution.
  fn plan_valid(&self, _plan: &Self::Plan) -> bool {
    true
  }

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

  /// Evaluates one typed host operation with already evaluated arguments.
  fn eval_host_op(
    &mut self,
    op: &HostOp,
    arg_li: &[OwnedDatum],
  ) -> impl Future<Output = Result<OwnedDatum>>;

  /// Executes one typed host operation that may return several values.
  ///
  /// `OUT` parameters and bulk collection operations use this form. The
  /// default wraps [`Self::eval_host_op`] as one value.
  fn exec_host_op(
    &mut self,
    op: &HostOp,
    arg_li: &[OwnedDatum],
  ) -> impl Future<Output = Result<Vec<OwnedDatum>>> {
    async move { self.eval_host_op(op, arg_li).await.map(|value| vec![value]) }
  }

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

  /// Delivers one notice, warning or log message to the client.
  fn emit_notice(&mut self, diagnostic: Diagnostic) -> impl Future<Output = Result<()>>;

  /// Cooperative checkpoint invoked at every statement and loop back-edge.
  ///
  /// A host checks its `AbortToken`, statement deadline and instruction budget
  /// here and may yield to the `hio` scheduler.
  fn checkpoint(&mut self) -> impl Future<Output = Result<()>>;
}

/// Mutable references delegate every host call to the underlying host.
///
/// PG PL/pgSQL and Oracle PL/SQL wrappers pass `&mut H` to the VM; this
/// blanket impl removes the dedicated `HostBorrow` adapter from both drivers.
impl<H: RoutineHostSpi> RoutineHostSpi for &mut H {
  type Cursor = H::Cursor;
  type Plan = H::Plan;

  fn prepare(
    &mut self,
    sql: &str,
    arg_li: &[OwnedDatum],
  ) -> impl Future<Output = Result<Self::Plan>> {
    (**self).prepare(sql, arg_li)
  }

  fn exec_plan(
    &mut self,
    plan: &Self::Plan,
    arg_li: &[OwnedDatum],
  ) -> impl Future<Output = Result<u64>> {
    (**self).exec_plan(plan, arg_li)
  }

  fn open_cursor_plan(
    &mut self,
    plan: Self::Plan,
    arg_li: &[OwnedDatum],
  ) -> impl Future<Output = Result<Self::Cursor>> {
    (**self).open_cursor_plan(plan, arg_li)
  }

  fn plan_valid(&self, plan: &Self::Plan) -> bool {
    (**self).plan_valid(plan)
  }

  fn exec_sql(&mut self, sql: &str, arg_li: &[OwnedDatum]) -> impl Future<Output = Result<u64>> {
    (**self).exec_sql(sql, arg_li)
  }

  fn open_cursor(
    &mut self,
    sql: &str,
    arg_li: &[OwnedDatum],
  ) -> impl Future<Output = Result<Self::Cursor>> {
    (**self).open_cursor(sql, arg_li)
  }

  fn close_cursor(&mut self, cursor: Self::Cursor) -> impl Future<Output = Result<()>> {
    (**self).close_cursor(cursor)
  }

  fn eval_host_op(
    &mut self,
    op: &HostOp,
    arg_li: &[OwnedDatum],
  ) -> impl Future<Output = Result<OwnedDatum>> {
    (**self).eval_host_op(op, arg_li)
  }

  fn exec_host_op(
    &mut self,
    op: &HostOp,
    arg_li: &[OwnedDatum],
  ) -> impl Future<Output = Result<Vec<OwnedDatum>>> {
    (**self).exec_host_op(op, arg_li)
  }

  fn push_savepoint(&mut self) -> impl Future<Output = Result<()>> {
    (**self).push_savepoint()
  }

  fn release_savepoint(&mut self) -> impl Future<Output = Result<()>> {
    (**self).release_savepoint()
  }

  fn rollback_savepoint(&mut self) -> impl Future<Output = Result<()>> {
    (**self).rollback_savepoint()
  }

  fn savepoint_depth(&self) -> usize {
    (**self).savepoint_depth()
  }

  fn commit(&mut self) -> impl Future<Output = Result<()>> {
    (**self).commit()
  }

  fn rollback(&mut self) -> impl Future<Output = Result<()>> {
    (**self).rollback()
  }

  fn emit_notice(&mut self, diagnostic: Diagnostic) -> impl Future<Output = Result<()>> {
    (**self).emit_notice(diagnostic)
  }

  fn checkpoint(&mut self) -> impl Future<Output = Result<()>> {
    (**self).checkpoint()
  }
}
