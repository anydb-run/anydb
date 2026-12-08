//! Set-returning table functions in `FROM`.
//!
//! The planner keeps a closed [`crate::IrStmt`] node set, so a PostgreSQL
//! `SETOF` function is described here instead of as an extra plan variant.
//! [`TableFunction`] records both the declared return shape and the argument
//! list, which is what `pg_listening_channels()` needs: it returns one `text`
//! column named after the function.

use anydb_base::SqlType;

use crate::{Ident, IrExpr, ObjectName};

/// One declared output column of a set-returning function.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SetofColumn {
  /// Column name.
  pub name: Ident,
  /// Column type.
  pub sql_type: SqlType,
}

impl SetofColumn {
  /// Builds one declared output column.
  pub fn new(name: impl Into<Ident>, sql_type: SqlType) -> Self {
    Self {
      name: name.into(),
      sql_type,
    }
  }
}

/// Declared return shape of a set-returning function.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum SetofShape {
  /// `SETOF <scalar>`; the caller names the single column.
  Scalar(SqlType),
  /// `RETURNS TABLE (...)` or `SETOF record` with declared columns.
  ColumnList(Vec<SetofColumn>),
  /// `SETOF record` with no declared columns.
  Record,
}

impl SetofShape {
  /// Number of declared output columns; `None` for an untyped record.
  pub fn width(&self) -> Option<usize> {
    match self {
      Self::Scalar(_) => Some(1),
      Self::ColumnList(column_li) => Some(column_li.len()),
      Self::Record => None,
    }
  }

  /// Type of one output column when the shape declares it.
  pub fn column_ty(&self, index: usize) -> Option<SqlType> {
    match self {
      Self::Scalar(ty) => (index == 0).then_some(*ty),
      Self::ColumnList(column_li) => column_li.get(index).map(|column| column.sql_type),
      Self::Record => None,
    }
  }
}

/// One set-returning function used as a `FROM` item.
#[derive(Debug, Clone, PartialEq)]
pub struct TableFunction {
  /// Function name.
  pub name: ObjectName,
  /// Argument list.
  pub arg_li: Vec<IrExpr>,
  /// Optional `AS alias`.
  pub alias: Option<Ident>,
  /// Declared return shape.
  pub returns: SetofShape,
}

impl TableFunction {
  /// Builds a table function.
  pub fn new(name: ObjectName, arg_li: Vec<IrExpr>, returns: SetofShape) -> Self {
    Self {
      name,
      arg_li,
      alias: None,
      returns,
    }
  }

  /// `pg_listening_channels()`: `SETOF text` under the function's own name.
  pub fn listening_channels() -> Self {
    Self {
      name: ObjectName::simple("pg_listening_channels"),
      arg_li: Vec::new(),
      alias: None,
      returns: SetofShape::Scalar(SqlType::Text),
    }
  }

  /// Output column name at `index` when the shape declares one.
  ///
  /// A scalar `SETOF` column takes the function's own name, while an untyped
  /// `SETOF record` declares no column and therefore has no name to report.
  pub fn column_name(&self, index: usize) -> Option<&Ident> {
    match &self.returns {
      SetofShape::ColumnList(column_li) => column_li.get(index).map(|column| &column.name),
      SetofShape::Scalar(_) => (index == 0).then(|| self.name.last()).flatten(),
      SetofShape::Record => None,
    }
  }
}
