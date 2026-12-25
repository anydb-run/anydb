//! Strict C-ABI bounds checks for function arguments and SPI column types.

use anydb_pg_abi::{AbiError, datum_to_spi_text, fmgr_arg_type, spi_col_type};
use anydb_plugin_core::{jsonb::jsonb_from_json_str, sqlstate::SQLSTATE_DATA_EXCEPTION};
use anydb_spi_type::{OwnedDatum, OwnedJsonb, SqlType};

#[test]
fn missing_argument_type_is_rejected_before_the_c_call() {
  assert_eq!(
    fmgr_arg_type(&[SqlType::Int4], 0, 1).expect("in-range argument type"),
    SqlType::Int4
  );
  let err = fmgr_arg_type(&[SqlType::Int4], 1, 2).expect_err("missing argument type");
  assert!(
    err.to_string().contains("missing SQL type for argument 1"),
    "unexpected diagnostic: {err}"
  );
}

#[test]
fn spi_column_type_rejects_out_of_range_indexes() {
  assert_eq!(
    spi_col_type(&[SqlType::Int4], 0).expect("in-range column type"),
    SqlType::Int4
  );
  let err = spi_col_type(&[SqlType::Int4], 1).expect_err("out-of-range column type");
  assert!(matches!(err, AbiError::UnsupportedType(_)));
}

#[test]
fn r3l8_04_datum_to_spi_text_propagates_corrupt_jsonb_error() {
  let valid = jsonb_from_json_str("{\"k\": 1}").expect("valid jsonb");
  assert_eq!(
    datum_to_spi_text(&OwnedDatum::Jsonb(valid)).expect("valid jsonb text"),
    Some(String::from("{\"k\":1}"))
  );
  assert_eq!(
    datum_to_spi_text(&OwnedDatum::Null).expect("null datum"),
    None
  );

  for corrupt in [vec![0x02, 0, 0, 0], vec![0x01, 0xff]] {
    let err = datum_to_spi_text(&OwnedDatum::Jsonb(OwnedJsonb::from(corrupt)))
      .expect_err("corrupt JSONB must return explicit AbiError rather than empty string");
    let AbiError::PgError(diag) = err else {
      panic!("expected AbiError::PgError for corrupt JSONB, got {err:?}");
    };
    assert_eq!(diag.sqlstate, SQLSTATE_DATA_EXCEPTION);
    assert!(!diag.message.is_empty());
  }
}
