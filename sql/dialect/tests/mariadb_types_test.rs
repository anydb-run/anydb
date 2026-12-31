//! MariaDB integer widths, `YEAR` normalization and `VECTOR(N)` bounds.

use anydb_spi_type::SqlType;
use anydb_sql_dialect::{
  MAX_VECTOR_DIM, MariaDbInt, normalize_year, normalize_year_text, validate_vector_dim,
};

#[test]
fn integer_family_reports_exact_signed_and_unsigned_bounds() {
  let case_li = [
    (
      MariaDbInt::Tiny,
      8,
      (i128::from(i8::MIN), i128::from(i8::MAX)),
      255,
    ),
    (
      MariaDbInt::Small,
      16,
      (i128::from(i16::MIN), i128::from(i16::MAX)),
      u16::MAX as u128,
    ),
    (MariaDbInt::Medium, 24, (-8_388_608, 8_388_607), 16_777_215),
    (
      MariaDbInt::Int,
      32,
      (i128::from(i32::MIN), i128::from(i32::MAX)),
      u32::MAX as u128,
    ),
    (
      MariaDbInt::Big,
      64,
      (i128::from(i64::MIN), i128::from(i64::MAX)),
      u64::MAX as u128,
    ),
  ];
  for (kind, width, signed, unsigned_max) in case_li {
    assert_eq!(kind.bit_width(), width);
    assert_eq!(kind.signed_bound(), signed);
    assert_eq!(kind.unsigned_bound(), (0, unsigned_max));
    assert!(kind.fits_signed(signed.0));
    assert!(kind.fits_signed(signed.1));
    assert!(!kind.fits_signed(signed.1 + 1));
    assert!(kind.fits_unsigned(unsigned_max));
    assert!(!kind.fits_unsigned(unsigned_max + 1));
  }
}

#[test]
fn integer_names_and_storage_types_round_trip() {
  for (name, kind, sql_type) in [
    ("TINYINT", MariaDbInt::Tiny, SqlType::Int1),
    ("smallint", MariaDbInt::Small, SqlType::Int2),
    ("INTEGER", MariaDbInt::Int, SqlType::Int4),
    ("bigint", MariaDbInt::Big, SqlType::Int8),
  ] {
    let parsed = MariaDbInt::from_name(name).expect("integer name");
    assert_eq!(parsed, kind);
    assert_eq!(parsed.sql_type(false), sql_type);
    assert_eq!(MariaDbInt::from_sql_type(sql_type), Some(kind));
  }
  // `MEDIUMINT` shares `Int4` storage, so the shared type maps back to `INT`.
  let medium = MariaDbInt::from_name("MEDIUMINT").expect("mediumint");
  assert_eq!(medium, MariaDbInt::Medium);
  assert_eq!(medium.sql_type(false), SqlType::Int4);
  assert_eq!(
    MariaDbInt::from_sql_type(SqlType::Int4),
    Some(MariaDbInt::Int)
  );
  assert_eq!(MariaDbInt::Tiny.sql_type(true), SqlType::Uint1);
  assert_eq!(MariaDbInt::from_name("decimal"), None);
}

#[test]
fn year_normalization_covers_two_digit_four_digit_and_zero_year() {
  for (raw, expected) in [
    (0, 0),
    (1, 2001),
    (69, 2069),
    (70, 1970),
    (99, 1999),
    (1901, 1901),
    (2155, 2155),
  ] {
    assert_eq!(normalize_year(raw), Some(expected), "numeric {raw}");
  }
  for raw in [-1, 100, 1900, 2156] {
    assert_eq!(normalize_year(raw), None, "numeric {raw}");
  }

  for (raw, expected) in [
    ("0", 2000),
    ("00", 2000),
    ("01", 2001),
    ("69", 2069),
    ("70", 1970),
    ("1901", 1901),
    ("2155", 2155),
    ("0000", 0),
  ] {
    assert_eq!(normalize_year_text(raw), Some(expected), "text {raw}");
  }
  for raw in [
    "", "  ", "19x1", "100", "0001", "0099", "1900", "2156", "10000",
  ] {
    assert_eq!(normalize_year_text(raw), None, "text {raw}");
  }
}

#[test]
fn vector_dimension_bounds_are_inclusive() {
  assert_eq!(validate_vector_dim(1), Some(1));
  assert_eq!(validate_vector_dim(384), Some(384));
  assert_eq!(validate_vector_dim(MAX_VECTOR_DIM), Some(MAX_VECTOR_DIM));
  assert_eq!(validate_vector_dim(0), None);
  assert_eq!(validate_vector_dim(MAX_VECTOR_DIM + 1), None);
}
