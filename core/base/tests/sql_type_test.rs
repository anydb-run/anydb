use anydb_base::{Oid, OidMap, SqlType};

#[test]
fn every_type_round_trip_through_oid() {
  for sql_type in SqlType::list() {
    assert_eq!(SqlType::from_oid(sql_type.oid()), Some(sql_type));
    assert!(!sql_type.name().is_empty());
  }
}

#[test]
fn extension_range_is_explicit() {
  assert!(SqlType::Int1.is_extension());
  assert!(SqlType::Uint128.is_extension());
  assert!(!SqlType::Int4.is_extension());
  assert_eq!(SqlType::Int8.oid(), Oid(20));
  assert_eq!(SqlType::Timestamp.oid(), Oid(1114));
  assert_eq!(SqlType::Uuid.oid(), Oid(2950));
}

#[test]
fn extension_type_uses_bit_width_name() {
  assert_eq!(SqlType::Int1.name(), "i8");
  assert_eq!(SqlType::Uint1.name(), "u8");
  assert_eq!(SqlType::Uint2.name(), "u16");
  assert_eq!(SqlType::Uint4.name(), "u32");
  assert_eq!(SqlType::Uint8.name(), "u64");
  assert_eq!(SqlType::Int128.name(), "i128");
  assert_eq!(SqlType::Uint128.name(), "u128");
}

const DIALECT_TYPE_LI: [SqlType; 7] = [
  SqlType::Year,
  SqlType::Set64,
  SqlType::BinaryFloat,
  SqlType::BinaryDouble,
  SqlType::Raw,
  SqlType::Blob,
  SqlType::Clob,
];

#[test]
fn dialect_types_round_trip_through_oid_and_array() {
  for sql_type in DIALECT_TYPE_LI {
    assert!(sql_type.is_extension());
    assert_eq!(SqlType::from_oid(sql_type.oid()), Some(sql_type));
    let array_oid = OidMap::array_oid(sql_type).expect("dialect type has an array OID");
    assert_eq!(OidMap::element_type(array_oid), Some(sql_type));
  }
}

#[test]
fn dialect_type_names_and_categories() {
  assert_eq!(SqlType::Year.name(), "year");
  assert_eq!(SqlType::Set64.name(), "set64");
  assert_eq!(SqlType::BinaryFloat.name(), "binary_float");
  assert_eq!(SqlType::BinaryDouble.name(), "binary_double");
  assert_eq!(SqlType::Raw.name(), "raw");
  assert_eq!(SqlType::Blob.name(), "blob");
  assert_eq!(SqlType::Clob.name(), "clob");
  assert!(SqlType::Year.is_integer());
  assert!(SqlType::BinaryFloat.is_numeric());
  assert!(SqlType::BinaryDouble.is_numeric());
  assert!(!SqlType::Set64.is_numeric());
  assert!(!SqlType::Clob.is_numeric());
}

#[test]
fn width_and_category() {
  assert_eq!(SqlType::Int4.fixed_width(), Some(4));
  assert_eq!(SqlType::Int128.fixed_width(), Some(16));
  assert_eq!(SqlType::Timestamp.fixed_width(), Some(8));
  assert_eq!(SqlType::Text.fixed_width(), None);
  assert!(SqlType::Numeric.is_numeric());
  assert!(SqlType::Float8.is_numeric());
  assert!(SqlType::Int4.is_integer());
  assert!(!SqlType::Text.is_integer());
  assert_eq!(SqlType::Timestamp.name(), "timestamp");
}
