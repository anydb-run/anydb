use anydb_base::{BatchChunk, Datum, SqlType};

#[test]
fn every_type_round_trip_through_type_id() {
  for sql_type in SqlType::list() {
    assert_eq!(SqlType::from_type_id(sql_type.type_id()), Some(sql_type));
    assert!(!sql_type.name().is_empty());
  }
}

#[test]
fn out_of_range_type_id_is_rejected() {
  let max = SqlType::list()
    .map(SqlType::type_id)
    .max()
    .expect("the type table is not empty");
  assert!(SqlType::from_type_id(max + 1).is_none());
  assert!(SqlType::from_type_id(u32::MAX).is_none());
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
fn dialect_type_round_trip_through_array() {
  for sql_type in DIALECT_TYPE_LI {
    assert_eq!(sql_type.array_of().array_element(), Some(sql_type));
  }
}

#[test]
fn dialect_type_name_and_category() {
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
fn aclitem_array_pairs_with_its_scalar() {
  assert_eq!(SqlType::AclItemArray.name(), "_aclitem");
  assert!(SqlType::AclItemArray.is_array());
  assert_eq!(SqlType::AclItem.array_of(), SqlType::AclItemArray);
  assert_eq!(
    SqlType::AclItemArray.array_element(),
    Some(SqlType::AclItem)
  );
  assert_eq!(SqlType::AclItemArray.array_of(), SqlType::AclItemArray);
}

#[test]
fn width_and_category() {
  let mut chunk = BatchChunk::new(&[SqlType::Int4, SqlType::Int128, SqlType::Timestamp]).unwrap();
  chunk
    .push_row(&[Datum::Int4(1), Datum::Int128(2_i128.into()), Datum::Null])
    .unwrap();
  assert_eq!(chunk.column(0).unwrap().as_slice().len(), 4);
  assert_eq!(chunk.column(1).unwrap().as_slice().len(), 16);
  assert_eq!(chunk.column(2).unwrap().as_slice().len(), 8);
  assert!(BatchChunk::new(&[SqlType::Text]).is_err());
  assert!(SqlType::Numeric.is_numeric());
  assert!(SqlType::Float8.is_numeric());
  assert!(SqlType::Int4.is_integer());
  assert!(!SqlType::Text.is_integer());
  assert_eq!(SqlType::Timestamp.name(), "timestamp");
}
