//! Strict C-ABI bounds checks for function arguments and SPI column types.

use anydb_pg_abi::{AbiError, fmgr_arg_type, spi_col_type};
use anydb_spi_type::SqlType;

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
