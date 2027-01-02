//! Strict C-ABI bounds checks for function arguments and SPI column types.

use anydb_pg_abi::{
  AbiError, datum_to_spi_text, fmgr_arg_type, parse_created_type_def, spi_col_type,
};
use anydb_plugin_core::{SQLSTATE_DATA_EXCEPTION, jsonb_from_json_str};
use anydb_spi_type::{Hash16, Hash32, OwnedDatum, OwnedDecimal, OwnedJsonb, SqlType};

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

#[test]
fn datum_to_spi_text_formats_hashes_with_single_hex_prefix() {
  let hash16 = Hash16::new([0xab; 16]);
  let hash32 = Hash32::new([0xcd; 32]);
  assert_eq!(
    datum_to_spi_text(&OwnedDatum::Hash16(hash16)).expect("hash16 text"),
    Some(format!("\\x{}", "ab".repeat(16)))
  );
  assert_eq!(
    datum_to_spi_text(&OwnedDatum::Hash32(Box::new(hash32))).expect("hash32 text"),
    Some(format!("\\x{}", "cd".repeat(32)))
  );
}

#[test]
fn gv7_72_datum_to_spi_text_uses_pg_bytea_hex_and_rejects_debug_fallback() {
  assert_eq!(
    datum_to_spi_text(&OwnedDatum::Bytea(vec![0xff, 0x00, 0xfe].into()))
      .expect("bytea formats as pg hex"),
    Some(String::from("\\xff00fe"))
  );
  assert_eq!(
    datum_to_spi_text(&OwnedDatum::Date(0)).expect("epoch date formats canonically"),
    Some(String::from("1970-01-01"))
  );
  let err = datum_to_spi_text(&OwnedDatum::Numeric(OwnedDecimal::from(vec![1, 2, 3])))
    .expect_err("opaque numeric without formatter must return explicit error");
  assert!(matches!(err, AbiError::UnsupportedType(_)), "{err:?}");
}

#[test]
fn gv7_77_parse_created_type_def_uses_sql_tokens_and_rejects_unknown_like() {
  let quoted = parse_created_type_def(
    "CREATE TYPE /* like = int8 */ ext.my_id ( INPUT = ext.my_in, OUTPUT = ext.my_out, LIKE = pg_catalog.int8 )",
  )
  .expect("valid LIKE = int8")
  .expect("create type def");
  assert_eq!(quoted.name.as_ref(), "my_id");
  assert_eq!(quoted.base_ty, SqlType::Int8);
  assert_eq!(quoted.input_func.as_deref(), Some("my_in"));
  assert_eq!(quoted.output_func.as_deref(), Some("my_out"));

  let no_space = parse_created_type_def("CREATE TYPE my_compact (LIKE=int8)")
    .expect("valid compact LIKE=int8")
    .expect("create type def");
  assert_eq!(no_space.base_ty, SqlType::Int8);

  let err = parse_created_type_def("CREATE TYPE bad_ext (LIKE = custom_unknown_type)")
    .expect_err("unknown LIKE base type must error instead of collapsing to text");
  assert!(matches!(err, AbiError::ControlParse(_)), "{err:?}");
}
