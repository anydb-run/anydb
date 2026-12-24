//! Stored routine invocation and output descriptors.

use anydb_spi_type::{OwnedDatum, SqlType};

/// Invocation descriptor for a SQL function or stored procedure call.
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

/// Output produced by a stored routine invocation.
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
