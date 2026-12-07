//! Engine-error to MariaDB diagnostic conversion coverage.

use anydb_base::Error as BaseError;
use anydb_mariadb_err::{Error, MariaDbDiag};
use anydb_sql_dialect::DialectDiag;

#[test]
fn shared_engine_errors_use_the_mariadb_dialect_policy() {
  let division = MariaDbDiag::from_error(&BaseError::DivisionByZero);
  assert_eq!(division.errno, 1365);
  assert_eq!(division.sqlstate, "22012");
  assert_eq!(division.message, "Division by 0");

  let missing = MariaDbDiag::from(&BaseError::UndefinedTable("orders"));
  assert_eq!(missing.errno, 1146);
  assert_eq!(missing.sqlstate, "42S02");
  assert_eq!(missing.message, "Table doesn't exist");

  let conflict = MariaDbDiag::from(&BaseError::Conflict);
  assert_eq!(conflict.errno, 1213);
  assert_eq!(conflict.sqlstate, "40001");

  let owned = MariaDbDiag::from(BaseError::DivisionByZero);
  assert_eq!(owned.errno, 1365);
  assert_eq!(owned.sqlstate, "22012");
}

#[test]
fn dialect_diagnostic_converts_without_losing_fields() {
  let diag = MariaDbDiag::from(DialectDiag {
    code: "42000",
    vendor_errno: 1064,
    message: "You have an error in your SQL syntax",
  });
  assert_eq!(diag.errno, 1064);
  assert_eq!(diag.sqlstate, "42000");
  assert_eq!(diag.message, "You have an error in your SQL syntax");
}

#[test]
fn error_keeps_base_and_native_variants() {
  let base = Error::from(BaseError::Conflict);
  let diag = base.diag();
  assert_eq!(diag.errno, 1213);
  assert_eq!(diag.sqlstate, "40001");

  let native = Error::native(&BaseError::DivisionByZero);
  let diag = native.diag();
  assert_eq!(diag.errno, 1365);
  assert_eq!(diag.sqlstate, "22012");
  assert_eq!(diag.message, "Division by 0");

  let explicit = Error::Native {
    code: "42000",
    vendor_errno: 1065,
    message: "Query was empty",
  };
  let diag = explicit.diag();
  assert_eq!(diag.errno, 1065);
  assert_eq!(diag.sqlstate, "42000");
  assert_eq!(diag.message, "Query was empty");
}
