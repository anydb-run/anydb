//! Per-core `!Send` stored routine host and cursor SPI contracts.

use core::future::Future;

use anydb_spi_type::{OwnedDatum, SqlType};

use crate::error::SqlResult;

/// Invocation descriptor passed to [`RoutineHostSpi`].
#[derive(Debug, Clone, PartialEq)]
pub struct RoutineCall {
  /// Optional schema qualifier.
  pub schema: Option<Box<str>>,
  /// Routine name.
  pub name: Box<str>,
  /// Positional argument values.
  pub arg_li: Vec<OwnedDatum>,
  /// Declared argument SQL types.
  pub arg_type_li: Vec<SqlType>,
  /// Expected return scalar or row element SQL type.
  pub out_type: SqlType,
  /// Whether the routine is expected to yield multiple rows.
  pub is_set_returning: bool,
}

impl RoutineCall {
  /// Builds a scalar routine call descriptor.
  pub fn scalar(
    schema: Option<&str>,
    name: &str,
    arg_li: Vec<OwnedDatum>,
    arg_type_li: Vec<SqlType>,
    out_type: SqlType,
  ) -> Self {
    Self {
      schema: schema.map(Box::from),
      name: Box::from(name),
      arg_li,
      arg_type_li,
      out_type,
      is_set_returning: false,
    }
  }
}

/// Output produced by [`RoutineHostSpi::invoke`].
#[derive(Debug, Clone, PartialEq)]
pub enum RoutineOut {
  /// Routine returned no value (`VOID`).
  Void,
  /// Routine returned a single scalar value.
  Scalar(OwnedDatum),
  /// Routine returned a materialized set of rows.
  RowSet(Vec<Vec<OwnedDatum>>),
  /// Routine opened a server-side cursor identified by handle.
  Cursor(u64),
}

/// Per-core `!Send` streaming cursor over rows yielded by a set-returning routine.
pub trait RoutineCursorSpi {
  /// Column SQL types in projection order.
  fn col_type_li(&self) -> &[SqlType];

  /// Advances the cursor and yields the next row, or `None` when exhausted.
  fn next_row(&mut self) -> impl Future<Output = SqlResult<Option<Vec<OwnedDatum>>>>;

  /// Releases resources held by this cursor.
  fn close(self) -> impl Future<Output = SqlResult<()>>;
}

/// Per-core `!Send` host runtime executing SQL functions and stored procedures.
pub trait RoutineHostSpi {
  /// Cursor type returned by [`Self::open_cursor`].
  type Cursor: RoutineCursorSpi;

  /// Invokes a routine with the supplied arguments.
  fn invoke(&mut self, call: &RoutineCall) -> impl Future<Output = SqlResult<RoutineOut>>;

  /// Opens a streaming cursor for a set-returning routine call.
  fn open_cursor(&mut self, call: &RoutineCall) -> impl Future<Output = SqlResult<Self::Cursor>>;

  /// Executes a nested SQL statement on behalf of a routine body and returns affected row count.
  fn exec_sql(
    &mut self,
    sql: &str,
    param_li: &[OwnedDatum],
  ) -> impl Future<Output = SqlResult<u64>>;

  /// Whether a routine with the given optional schema and name is registered.
  fn has_routine(&self, schema: Option<&str>, name: &str) -> bool;
}
