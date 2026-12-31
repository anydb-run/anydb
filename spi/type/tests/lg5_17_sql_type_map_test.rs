//! LG5_17 tests for the single variant-to-`SqlType` table shared by both scalar
//! representations.

use anydb_spi_type::{
  ArrayRef, BitRef, CompactI128, CompactU128, Datum, DecimalRef, Hash16, InetAddr, JsonbRef,
  SqlInterval, SqlType, TsQueryRef, TsVectorRef, UuidBytes, encode_bit_wire,
};

/// The generated mapping is a `const fn`, so callers resolve a type at compile time.
const COMPILE_TIME_TYPE_LI: [Option<SqlType>; 5] = [
  Datum::Null.sql_type(),
  Datum::Bool(true).sql_type(),
  Datum::TimeTz(0, 28_800).sql_type(),
  Datum::Array(ArrayRef::new(b"")).sql_type(),
  Datum::Text("hi").sql_type(),
];

#[test]
fn sql_type_is_resolved_at_compile_time() {
  assert_eq!(
    COMPILE_TIME_TYPE_LI,
    [
      None,
      Some(SqlType::Bool),
      Some(SqlType::TimeTz),
      Some(SqlType::AnyArray),
      Some(SqlType::Text),
    ]
  );
}

#[test]
fn every_variant_maps_to_its_sql_type() {
  let bit_wire = encode_bit_wire(3, &[0b1010_0000]).expect("bit wire");
  let bit = BitRef::from_wire(&bit_wire).expect("bit view");
  let tsvector_wire = [1_u8, 3, b'f', b'o', b'o', 0, b'A'];
  let tsquery_wire = [0x01_u8, 3, b'f', b'o', b'o'];
  let tsvector = TsVectorRef::from_wire(&tsvector_wire).expect("tsvector view");
  let tsquery = TsQueryRef::from_wire(&tsquery_wire).expect("tsquery view");
  let vector = [1.0_f32, 2.5];
  let hash32 = [0x11_u8; 32];

  let case_li: [(Datum<'_>, Option<SqlType>); 35] = [
    (Datum::Null, None),
    (Datum::Bool(true), Some(SqlType::Bool)),
    (Datum::Int1(-1), Some(SqlType::Int1)),
    (Datum::Uint1(1), Some(SqlType::Uint1)),
    (Datum::Int2(-2), Some(SqlType::Int2)),
    (Datum::Uint2(2), Some(SqlType::Uint2)),
    (Datum::Int4(-4), Some(SqlType::Int4)),
    (Datum::Uint4(4), Some(SqlType::Uint4)),
    (Datum::Int8(-8), Some(SqlType::Int8)),
    (Datum::Uint8(8), Some(SqlType::Uint8)),
    (
      Datum::Int128(CompactI128::from_i128(-16)),
      Some(SqlType::Int128),
    ),
    (
      Datum::Uint128(CompactU128::from_u128(16)),
      Some(SqlType::Uint128),
    ),
    (Datum::Float4(1.5), Some(SqlType::Float4)),
    (Datum::Float8(2.5), Some(SqlType::Float8)),
    (Datum::Text("hi"), Some(SqlType::Text)),
    (Datum::Bytea(b"hi"), Some(SqlType::Bytea)),
    (Datum::Uuid(UuidBytes::new([1; 16])), Some(SqlType::Uuid)),
    (Datum::Hash16(Hash16::new([2; 16])), Some(SqlType::Hash16)),
    (Datum::Hash32(&hash32), Some(SqlType::Hash32)),
    (Datum::Timestamp(1_000_000), Some(SqlType::Timestamp)),
    (Datum::Date(19_723), Some(SqlType::Date)),
    (Datum::Time(3_600_000_000), Some(SqlType::Time)),
    (Datum::TimeTz(3_600_000_000, 28_800), Some(SqlType::TimeTz)),
    (
      Datum::Interval(SqlInterval {
        month: 1,
        day: 2,
        micro: 3,
      }),
      Some(SqlType::Interval),
    ),
    (Datum::Vector(&vector), Some(SqlType::Vector)),
    (Datum::Oid(26), Some(SqlType::Oid)),
    (Datum::Jsonb(JsonbRef::new(b"{}")), Some(SqlType::Jsonb)),
    (
      Datum::Inet(InetAddr::v4([10, 0, 0, 1], 24).expect("valid v4")),
      Some(SqlType::Inet),
    ),
    (
      Datum::Numeric(DecimalRef::new(b"\x01")),
      Some(SqlType::Numeric),
    ),
    // Every array flavour reports the `anyarray` family, never an element type.
    (
      Datum::Array(ArrayRef::new(b"\x02")),
      Some(SqlType::AnyArray),
    ),
    (
      Datum::MacAddr([0x02, 0, 0, 0, 0, 1]),
      Some(SqlType::MacAddr),
    ),
    (
      Datum::MacAddr8([0x02, 0, 0, 0, 0, 1, 0, 2]),
      Some(SqlType::MacAddr8),
    ),
    // `bit` and `varbit` share one wire layout and report `varbit`.
    (Datum::Bit(bit), Some(SqlType::VarBit)),
    (Datum::TsVector(tsvector), Some(SqlType::TsVector)),
    (Datum::TsQuery(tsquery), Some(SqlType::TsQuery)),
  ];

  for (datum, expect) in case_li {
    assert_eq!(datum.sql_type(), expect, "{datum:?}");
    let owned = datum.to_owned();
    assert_eq!(owned.as_datum(), datum);
    assert_eq!(owned.sql_type(), expect, "{datum:?}");
  }
}
