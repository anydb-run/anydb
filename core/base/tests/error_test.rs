use std::io;

use anydb_base::Error;

#[test]
fn sqlstate_maps_every_category() {
  assert_eq!(Error::NumericOutOfRange("int4").sqlstate(), "22003");
  assert_eq!(Error::DivisionByZero.sqlstate(), "22012");
  assert_eq!(Error::NumericInvalid("nan").sqlstate(), "22P02");
  assert_eq!(Error::NumericNotFinite.sqlstate(), "22003");
  assert_eq!(Error::Permission.sqlstate(), "42501");
  assert_eq!(Error::SysTenant.sqlstate(), "42501");
  assert_eq!(Error::Conflict.sqlstate(), "40001");
  assert_eq!(Error::LimitExceeded("plan").sqlstate(), "54000");
  assert_eq!(Error::UndefinedTable("t").sqlstate(), "42P01");
  assert_eq!(Error::DuplicateTable("t").sqlstate(), "42P07");
  assert_eq!(Error::DatumType.sqlstate(), "42804");
  assert_eq!(Error::KeyRange("empty").sqlstate(), "22023");
  assert_eq!(Error::Scope("name").sqlstate(), "22023");
  assert_eq!(Error::Tso("length").sqlstate(), "22000");
  assert_eq!(Error::Batch("width").sqlstate(), "08P01");
  assert_eq!(Error::Protocol("frame").sqlstate(), "08P01");
  assert_eq!(Error::Codec("magic").sqlstate(), "22000");
  assert_eq!(Error::Catalog("missing").sqlstate(), "42P01");
  assert_eq!(Error::Sql("syntax").sqlstate(), "42601");
  assert_eq!(Error::Auth.sqlstate(), "28000");
  assert_eq!(
    Error::Io(io::Error::new(io::ErrorKind::BrokenPipe, "eof")).sqlstate(),
    "58030"
  );
}

#[test]
fn diag_uses_neutral_table_wording() {
  let diag = Error::UndefinedTable("orders").to_diag();
  assert_eq!(diag.message.as_str(), "table \"orders\" does not exist");
  assert_eq!(diag.table.as_deref(), Some("orders"));

  let duplicate = Error::DuplicateTable("orders").to_diag();
  assert_eq!(
    duplicate.message.as_str(),
    "table \"orders\" already exists"
  );
  assert_eq!(duplicate.table.as_deref(), Some("orders"));
}

#[test]
fn conflict_is_retryable() {
  assert!(Error::Conflict.is_retryable());
  assert!(!Error::Permission.is_retryable());
}

#[test]
fn text_and_parameter_error_use_standard_sqlstate() {
  assert_eq!(Error::InvalidText("array").sqlstate(), "22P02");
  assert_eq!(Error::InvalidParameter("jsonb").sqlstate(), "22023");
  assert_eq!(
    Error::InvalidText("array").to_string(),
    "invalid input syntax: array"
  );
  assert_eq!(
    Error::InvalidParameter("key").to_string(),
    "invalid parameter value: key"
  );
}
