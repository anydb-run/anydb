use anydb_base::{Oid, OidMap};
use anydb_spi_type::SqlType;
use ihash::{HashSet, HashSetExt};

#[test]
fn fd2_19_extension_oids_round_trip_and_partition_scalar_array_ranges() {
  let ext_pairs = [
    (
      SqlType::Int1,
      SqlType::Int1Array,
      OidMap::INT1,
      OidMap::INT1_ARRAY,
    ),
    (
      SqlType::Uint1,
      SqlType::Uint1Array,
      OidMap::UINT1,
      OidMap::UINT1_ARRAY,
    ),
    (
      SqlType::Uint2,
      SqlType::Uint2Array,
      OidMap::UINT2,
      OidMap::UINT2_ARRAY,
    ),
    (
      SqlType::Uint4,
      SqlType::Uint4Array,
      OidMap::UINT4,
      OidMap::UINT4_ARRAY,
    ),
    (
      SqlType::Uint8,
      SqlType::Uint8Array,
      OidMap::UINT8,
      OidMap::UINT8_ARRAY,
    ),
    (
      SqlType::Int128,
      SqlType::Int128Array,
      OidMap::INT128,
      OidMap::INT128_ARRAY,
    ),
    (
      SqlType::Uint128,
      SqlType::Uint128Array,
      OidMap::UINT128,
      OidMap::UINT128_ARRAY,
    ),
    (
      SqlType::Vector,
      SqlType::VectorArray,
      OidMap::VECTOR,
      OidMap::VECTOR_ARRAY,
    ),
    (
      SqlType::Year,
      SqlType::YearArray,
      OidMap::YEAR,
      OidMap::YEAR_ARRAY,
    ),
    (
      SqlType::Set64,
      SqlType::Set64Array,
      OidMap::SET64,
      OidMap::SET64_ARRAY,
    ),
    (
      SqlType::BinaryFloat,
      SqlType::BinaryFloatArray,
      OidMap::BINARY_FLOAT,
      OidMap::BINARY_FLOAT_ARRAY,
    ),
    (
      SqlType::BinaryDouble,
      SqlType::BinaryDoubleArray,
      OidMap::BINARY_DOUBLE,
      OidMap::BINARY_DOUBLE_ARRAY,
    ),
    (
      SqlType::Raw,
      SqlType::RawArray,
      OidMap::RAW,
      OidMap::RAW_ARRAY,
    ),
    (
      SqlType::Blob,
      SqlType::BlobArray,
      OidMap::BLOB,
      OidMap::BLOB_ARRAY,
    ),
    (
      SqlType::Clob,
      SqlType::ClobArray,
      OidMap::CLOB,
      OidMap::CLOB_ARRAY,
    ),
    (
      SqlType::Hash16,
      SqlType::Hash16Array,
      OidMap::HASH16,
      OidMap::HASH16_ARRAY,
    ),
    (
      SqlType::Hash32,
      SqlType::Hash32Array,
      OidMap::HASH32,
      OidMap::HASH32_ARRAY,
    ),
    (
      SqlType::Citext,
      SqlType::CitextArray,
      OidMap::CITEXT,
      OidMap::CITEXT_ARRAY,
    ),
    (
      SqlType::Hstore,
      SqlType::HstoreArray,
      OidMap::HSTORE,
      OidMap::HSTORE_ARRAY,
    ),
  ];

  for (idx, (scalar, array, scalar_oid, array_oid)) in ext_pairs.into_iter().enumerate() {
    assert_eq!(OidMap::oid(scalar), Oid::new(scalar_oid));
    assert_eq!(OidMap::oid(array), Oid::new(array_oid));
    assert_eq!(OidMap::from_oid(Oid::new(scalar_oid)), Some(scalar));
    assert_eq!(OidMap::from_oid(Oid::new(array_oid)), Some(array));
    assert_eq!(OidMap::array_oid(scalar), Some(Oid::new(array_oid)));
    assert_eq!(OidMap::element_type(Oid::new(array_oid)), Some(scalar));
    assert!(OidMap::is_extension(scalar));
    assert!(OidMap::is_extension(array));
    assert!(scalar_oid > OidMap::EXT_BASE && scalar_oid < OidMap::ARRAY_EXT_BASE);
    assert!(array_oid > OidMap::ARRAY_EXT_BASE);
    if idx > 0 {
      assert!(scalar_oid > ext_pairs[idx - 1].2);
      assert!(array_oid > ext_pairs[idx - 1].3);
    }
  }

  for builtin in [
    SqlType::Bool,
    SqlType::Int4,
    SqlType::Text,
    SqlType::Numeric,
  ] {
    assert!(!OidMap::is_extension(builtin));
  }
  assert_eq!(OidMap::from_oid(Oid::new(OidMap::EXT_BASE)), None);
  assert_eq!(OidMap::from_oid(Oid::new(OidMap::ARRAY_EXT_BASE)), None);

  let mut seen = HashSet::new();
  for ty in SqlType::list() {
    let oid = OidMap::oid(ty);
    assert!(seen.insert(oid), "duplicate OID {oid:?} for {ty:?}");
    assert_eq!(OidMap::from_oid(oid), Some(ty));
  }
}
