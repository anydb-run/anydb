//! TiKV 9 table-scan wire whitelist and column default encoding tests (`r15k4`).

use anydb_base::{OwnedDatum, SqlDecimal, SqlInterval, SqlType};
use anydb_tuple::{
  DECIMAL_INFINITY, DECIMAL_NAN, DECIMAL_NEG_INFINITY, KeyDatum, decode_value,
  encode_date_wire, encode_decimal_value, encode_tikv_column_default, is_tikv_table_scan_wire,
};

use super::TestResult;

#[test]
fn excludes_mismatched_and_unbounded_types() {
  for ty in [
    SqlType::Interval,
    SqlType::Int128,
    SqlType::Uint128,
    SqlType::TimeTz,
    SqlType::Json,
    SqlType::Jsonb,
    SqlType::AnyArray,
    SqlType::Int4Array,
    SqlType::TextArray,
    SqlType::Int2Vector,
    SqlType::OidVector,
    SqlType::Unknown,
    SqlType::Money,
  ] {
    assert!(
      !is_tikv_table_scan_wire(ty, None, None, true),
      "{ty:?} must stay local"
    );
  }
  assert!(!is_tikv_table_scan_wire(SqlType::Numeric, None, None, true));
  assert!(is_tikv_table_scan_wire(SqlType::Numeric, Some(10), Some(2), true));
  assert!(is_tikv_table_scan_wire(SqlType::Numeric, Some(15), Some(2), true));
  assert!(is_tikv_table_scan_wire(SqlType::Numeric, Some(38), Some(30), true));
  assert!(!is_tikv_table_scan_wire(SqlType::Numeric, Some(10), Some(2), false));
  assert!(!is_tikv_table_scan_wire(SqlType::Numeric, Some(15), Some(2), false));
  assert!(!is_tikv_table_scan_wire(SqlType::Numeric, Some(38), Some(30), false));
  assert!(!is_tikv_table_scan_wire(SqlType::Numeric, Some(15), None, true));
  assert!(!is_tikv_table_scan_wire(SqlType::Numeric, None, Some(2), true));
  assert!(!is_tikv_table_scan_wire(SqlType::Numeric, Some(0), Some(0), true));
  assert!(!is_tikv_table_scan_wire(SqlType::Numeric, Some(39), Some(2), true));
  assert!(!is_tikv_table_scan_wire(SqlType::Numeric, Some(38), Some(31), true));
  assert!(!is_tikv_table_scan_wire(SqlType::Numeric, Some(4), Some(5), true));
}

#[test]
fn allows_tpch_clickbench_and_safe_scalar_types() {
  for ty in [
    SqlType::Bool,
    SqlType::Int1,
    SqlType::Int2,
    SqlType::Int4,
    SqlType::Int8,
    SqlType::Uint1,
    SqlType::Uint2,
    SqlType::Uint4,
    SqlType::Uint8,
    SqlType::Oid,
    SqlType::Float4,
    SqlType::Float8,
    SqlType::BinaryFloat,
    SqlType::BinaryDouble,
    SqlType::Text,
    SqlType::Varchar,
    SqlType::Char,
    SqlType::Bpchar,
    SqlType::Bytea,
    SqlType::Blob,
    SqlType::Clob,
    SqlType::Raw,
    SqlType::Date,
    SqlType::Time,
    SqlType::Timestamp,
    SqlType::TimestampTz,
    SqlType::Uuid,
    SqlType::Inet,
    SqlType::Cidr,
  ] {
    assert!(
      is_tikv_table_scan_wire(ty, None, None, true),
      "{ty:?} must be pushable"
    );
  }
  assert!(is_tikv_table_scan_wire(SqlType::Numeric, Some(15), Some(2), true));
  assert!(is_tikv_table_scan_wire(SqlType::Numeric, Some(38), Some(30), true));
  assert!(!is_tikv_table_scan_wire(SqlType::Numeric, Some(15), Some(2), false));
  assert!(!is_tikv_table_scan_wire(SqlType::Numeric, Some(38), Some(30), false));
}

#[test]
fn encodes_column_defaults_and_rejects_unencodable_values() -> TestResult {
  let int_raw = encode_tikv_column_default(SqlType::Int4, None, None, true, &OwnedDatum::Int4(42))
    .ok_or(anydb_tuple::Error::Decimal)?;
  assert_eq!(decode_value(&mut int_raw.as_slice())?, KeyDatum::Int(42));

  let bool_raw =
    encode_tikv_column_default(SqlType::Bool, None, None, true, &OwnedDatum::Bool(true))
      .ok_or(anydb_tuple::Error::Decimal)?;
  assert_eq!(decode_value(&mut bool_raw.as_slice())?, KeyDatum::Int(1));

  let bool_false =
    encode_tikv_column_default(SqlType::Bool, None, None, true, &OwnedDatum::Bool(false))
      .ok_or(anydb_tuple::Error::Decimal)?;
  assert_eq!(decode_value(&mut bool_false.as_slice())?, KeyDatum::Int(0));

  for days in [i32::MIN, 0, 19_000, i32::MAX] {
    let date_raw =
      encode_tikv_column_default(SqlType::Date, None, None, true, &OwnedDatum::Date(days))
        .ok_or(anydb_tuple::Error::Temporal("date default"))?;
    assert_eq!(
      decode_value(&mut date_raw.as_slice())?,
      KeyDatum::Int(encode_date_wire(days))
    );
  }

  let dec = SqlDecimal::small(12345, 2);
  let dec_raw = encode_tikv_column_default(
    SqlType::Numeric,
    Some(15),
    Some(2),
    true,
    &OwnedDatum::Numeric(dec.clone()),
  )
  .ok_or(anydb_tuple::Error::Decimal)?;
  assert!(matches!(
    decode_value(&mut dec_raw.as_slice())?,
    KeyDatum::Decimal(_)
  ));
  assert!(
    encode_tikv_column_default(
      SqlType::Numeric,
      Some(15),
      Some(2),
      false,
      &OwnedDatum::Numeric(dec),
    )
    .is_none()
  );

  let null_raw = encode_tikv_column_default(SqlType::Int4, None, None, true, &OwnedDatum::Null)
    .ok_or(anydb_tuple::Error::Decimal)?;
  assert_eq!(decode_value(&mut null_raw.as_slice())?, KeyDatum::Null);

  // Reject non-finite decimals and floats.
  for bad_dec in [
    SqlDecimal::NaN,
    SqlDecimal::Infinity,
    SqlDecimal::NegInfinity,
  ] {
    assert!(
      encode_tikv_column_default(
        SqlType::Numeric,
        Some(15),
        Some(2),
        true,
        &OwnedDatum::Numeric(bad_dec),
      )
      .is_none()
    );
  }
  assert!(
    encode_tikv_column_default(
      SqlType::Float8,
      None,
      None,
      true,
      &OwnedDatum::Float8(f64::NAN)
    )
    .is_none()
  );
  assert!(
    encode_tikv_column_default(
      SqlType::Float8,
      None,
      None,
      true,
      &OwnedDatum::Float8(f64::INFINITY)
    )
    .is_none()
  );

  // Reject unsupported types and mismatched datum variants.
  assert!(
    encode_tikv_column_default(
      SqlType::Interval,
      None,
      None,
      true,
      &OwnedDatum::Interval(SqlInterval {
        month: 0,
        day: 1,
        micro: 0,
      }),
    )
    .is_none()
  );
  assert!(
    encode_tikv_column_default(SqlType::Int4, None, None, true, &OwnedDatum::Bool(true)).is_none()
  );
  assert!(
    encode_tikv_column_default(
      SqlType::Numeric,
      None,
      None,
      true,
      &OwnedDatum::Numeric(SqlDecimal::small(1, 0)),
    )
    .is_none()
  );
  Ok(())
}

#[test]
fn bounded_numeric_non_finite_sentinels_stay_off_tikv_table_scan() -> TestResult {
  assert!(!is_tikv_table_scan_wire(SqlType::Numeric, Some(10), Some(2), false));
  let mut buf = Vec::new();
  for (value, marker) in [
    (SqlDecimal::NaN, DECIMAL_NAN),
    (SqlDecimal::Infinity, DECIMAL_INFINITY),
    (SqlDecimal::NegInfinity, DECIMAL_NEG_INFINITY),
  ] {
    encode_decimal_value(&value, &mut buf)?;
    assert_eq!(buf.as_slice(), &[marker]);
    assert!(
      encode_tikv_column_default(
        SqlType::Numeric,
        Some(10),
        Some(2),
        true,
        &OwnedDatum::Numeric(value),
      )
      .is_none()
    );
  }
  Ok(())
}
