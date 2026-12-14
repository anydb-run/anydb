//! Verifies the shared plugin argument conversions.

use anydb_base::{OwnedDatum, SQLSTATE_INVALID_PARAMETER_VALUE};
use anydb_plugin_spi::{arity_err, datum_i32, datum_str};

#[test]
fn datum_str_borrows_text_and_validates_bytea() {
  assert_eq!(
    datum_str(&OwnedDatum::Text("hello".into())).expect("text"),
    "hello"
  );
  assert_eq!(
    datum_str(&OwnedDatum::Bytea(b"raw".to_vec().into())).expect("utf8 bytea"),
    "raw"
  );
  let invalid = datum_str(&OwnedDatum::Bytea(vec![0xFF].into())).expect_err("invalid utf8");
  assert_eq!(invalid.sqlstate, SQLSTATE_INVALID_PARAMETER_VALUE);
  let wrong = datum_str(&OwnedDatum::Int4(1)).expect_err("wrong type");
  assert_eq!(wrong.sqlstate, SQLSTATE_INVALID_PARAMETER_VALUE);
}

#[test]
fn datum_i32_accepts_integer_widths_and_rejects_overflow() {
  assert_eq!(datum_i32(&OwnedDatum::Int2(7)).expect("int2"), 7);
  assert_eq!(datum_i32(&OwnedDatum::Int4(8)).expect("int4"), 8);
  assert_eq!(datum_i32(&OwnedDatum::Int8(9)).expect("int8"), 9);
  let overflow = datum_i32(&OwnedDatum::Int8(i64::from(i32::MAX) + 1)).expect_err("overflow");
  assert_eq!(overflow.sqlstate, SQLSTATE_INVALID_PARAMETER_VALUE);
}

#[test]
fn arity_err_names_the_function_and_argument_count() {
  let err = arity_err("demo_fn", 3);
  assert_eq!(err.sqlstate, SQLSTATE_INVALID_PARAMETER_VALUE);
  assert!(err.message.contains("demo_fn"));
  assert!(err.message.contains('3'));
}
