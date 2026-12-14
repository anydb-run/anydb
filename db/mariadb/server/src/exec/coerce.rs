//! MariaDB assignment coercion from literal text into column storage values.
//!
//! The shared executor hands every `INSERT`, `UPDATE` and `MERGE` assignment
//! to the dialect host, so a text literal such as `'2024-01-02'` must become
//! the stored representation of its target column here. Without this step a
//! `DATE` column keeps the ten raw text bytes and every later scan fails to
//! decode the row.

use anydb_base::{Datum, OwnedDatum, SqlDiag};
use anydb_catalog::ColumnMeta;
use anydb_exec::Error as ExecError;
use anydb_expr::{EvalCtx, cast_datum};

/// Converts one assigned value to the storage representation of `col`.
pub(crate) fn coerce_for_column(
  col: &ColumnMeta,
  value: OwnedDatum,
) -> Result<OwnedDatum, ExecError> {
  if value.is_null() {
    return Ok(OwnedDatum::Null);
  }
  let datum = value.as_datum();
  if datum.sql_type() == Some(col.pg_type) {
    return Ok(value);
  }
  let col_li: [Datum<'_>; 0] = [];
  let param_li: [Datum<'_>; 0] = [];
  let ctx = EvalCtx::new(&col_li, &param_li);
  cast_datum(datum, col.pg_type, &ctx)
    .map(OwnedDatum::from)
    .map_err(|_| {
      ExecError::Diag(Box::new(SqlDiag::new(
        "22007",
        format!("Incorrect value for column '{}'", col.name.as_str()),
      )))
    })
}
