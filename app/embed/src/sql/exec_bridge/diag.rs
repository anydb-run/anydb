//! Executor error conversion and clock helpers.

use super::*;

pub(crate) fn exec_diag(err: ExecError) -> Box<PgDiag> {
  if let ExecError::Base(base) = &err {
    // The shared error carries neutral `table` wording; PostgreSQL reports
    // the relation form with the exact object name.
    match base {
      Error::UndefinedTable(name) => {
        return Box::new(PgErr::relation_does_not_exist(name));
      }
      Error::DuplicateTable(name) => {
        return Box::new(PgErr::relation_already_exists(name));
      }
      _ => {}
    }
    let diag = PgDialect::map_error(base);
    return pg_error(diag.code, diag.message);
  }
  let diag = err.to_diag();
  pg_error(diag.sqlstate, diag.message)
}

pub(crate) fn store_diag(err: impl fmt::Display) -> Box<PgDiag> {
  pg_error(SQLSTATE_INTERNAL_ERROR, err.to_string())
}

pub(crate) fn internal(message: &str) -> Box<PgDiag> {
  pg_error(SQLSTATE_INTERNAL_ERROR, message)
}

pub(super) fn plan_diag_err(err: PlanError) -> Box<PgDiag> {
  Box::new(err.to_diag())
}

pub(crate) fn now_sec() -> i64 {
  now_us() / 1_000_000
}
